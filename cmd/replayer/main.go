// Copyright 2025 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/cmd"
	"github.com/pingcap/tiproxy/pkg/manager/cert"
	"github.com/pingcap/tiproxy/pkg/manager/health"
	"github.com/pingcap/tiproxy/pkg/manager/id"
	"github.com/pingcap/tiproxy/pkg/manager/logger"
	"github.com/pingcap/tiproxy/pkg/manager/memory"
	"github.com/pingcap/tiproxy/pkg/proxy/backend"
	"github.com/pingcap/tiproxy/pkg/server/api"
	replaycmd "github.com/pingcap/tiproxy/pkg/sqlreplay/cmd"
	mgrrp "github.com/pingcap/tiproxy/pkg/sqlreplay/manager"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/replay"
	"github.com/pingcap/tiproxy/pkg/util/versioninfo"
	"github.com/spf13/cobra"
	"go.uber.org/atomic"
)

func main() {
	rootCmd := &cobra.Command{
		Use:     os.Args[0],
		Short:   "start the replayer",
		Version: fmt.Sprintf("%s, commit %s", versioninfo.TiProxyVersion, versioninfo.TiProxyGitHash),
	}
	rootCmd.SetOut(os.Stdout)
	rootCmd.SetErr(os.Stderr)

	addr := rootCmd.PersistentFlags().String("addr", "127.0.0.1:4000", "the downstream address to connect to")
	input := rootCmd.PersistentFlags().String("input", "", "absolute directory for traffic files; must be under one of --allowed-dirs")
	speed := rootCmd.PersistentFlags().Float64("speed", 1, "replay speed")
	username := rootCmd.PersistentFlags().String("username", "root", "the username to connect to TiDB for replay")
	password := rootCmd.PersistentFlags().String("password", "", "the password to connect to TiDB for replay")
	readonly := rootCmd.PersistentFlags().Bool("read-only", false, "only replay read-only queries, default is false")
	format := rootCmd.PersistentFlags().String("format", "", "the format of traffic files")
	logFile := rootCmd.PersistentFlags().String("log-file", "", "the output log file")
	cmdStartTime := rootCmd.PersistentFlags().Time("command-start-time", time.Time{}, []string{time.RFC3339, time.RFC3339Nano}, "the start time to replay the traffic, format is RFC3339. The command before this start time will be ignored.")
	cmdEndTime := rootCmd.PersistentFlags().Time("command-end-time", time.Time{}, []string{time.RFC3339, time.RFC3339Nano}, "the end time to replay the traffic, format is RFC3339. The command whose end ts is before this end time will be ignored.")
	ignoreErrs := rootCmd.PersistentFlags().Bool("ignore-errs", false, "ignore errors when replaying")
	bufSize := rootCmd.PersistentFlags().Int("bufsize", 100000, "the size of buffer for reordering commands from audit files. 0 means no buffering.")
	pprofAddr := rootCmd.PersistentFlags().String("pprof-addr", "", "the address to listen on for pprof, e.g. localhost:6060. By default pprof is disabled.")
	psCloseStrategy := rootCmd.PersistentFlags().String("ps-close", "directed", "the strategy to close prepared statements. Supported values: directed (close when the original prepared statement closed), always (close the prepared statement right after it's executed), never (never close prepared statements). Default is directed.")
	dryRun := rootCmd.PersistentFlags().Bool("dry-run", false, "dry run, don't connect to TiDB")
	checkPointFilePath := rootCmd.PersistentFlags().String("checkpoint-path", "", "absolute file path for the replay checkpoint. If the file exists and is not empty, replay resumes from it. The path must be under one of --allowed-dirs.")
	dynamicInput := rootCmd.PersistentFlags().Bool("dynamic-input", false, "enable dynamic input mode, which watches the input directory for new traffic folders and replays them automatically.")
	replayerCount := rootCmd.PersistentFlags().Uint64("replayer-count", 1, "the total number of replayer instances running concurrently. Used only when dynamic-input is enabled.")
	replayerIndex := rootCmd.PersistentFlags().Uint64("replayer-index", 0, "the index of this replayer instance. Used only when dynamic-input is enabled.")
	outputPath := rootCmd.PersistentFlags().String("output-path", "", "absolute file path for replayed SQL. Empty means do not write it. The path must be under one of --allowed-dirs.")
	allowedDirs := rootCmd.PersistentFlags().StringSlice("allowed-dirs", nil, "absolute local directories; input, checkpoint-path, and output-path must be under one of them")
	serviceMode := rootCmd.PersistentFlags().Bool("service-mode", false, "run replayer in service mode")
	logLevel := rootCmd.PersistentFlags().String("log-level", "info", "the log level: debug, info, warn, error, dpanic, panic, fatal")
	startTime := rootCmd.PersistentFlags().Time("start-time", time.Now(), []string{time.RFC3339, time.RFC3339Nano}, "the time to start the replay. Format is RFC3339. Default is the current time.")
	filterCommandWithRetry := rootCmd.PersistentFlags().Bool("filter-command-with-retry", false, "filter out commands that are retries according to the audit log.")
	userAllowlist := rootCmd.PersistentFlags().StringSlice("user-allowlist", nil, "for audit log format only: USER values to replay (case-insensitive, normalized to lowercase); if set, lines whose [USER=...] is not listed are skipped (repeat flag or use comma-separated values).")
	waitOnEOF := rootCmd.PersistentFlags().Bool("wait-on-eof", false, "wait for the next file when all the files are read.")
	redactInfoLog := rootCmd.PersistentFlags().String("redact-info-log", "true", "redact sensitive information in traffic replay report tables: true, false, or marker")

	rootCmd.RunE = func(cmd *cobra.Command, _ []string) error {
		// set up general managers
		var redactLog config.RedactInfoLogType
		if err := redactLog.UnmarshalJSON([]byte(strconv.Quote(*redactInfoLog))); err != nil {
			return err
		}
		cfg := &config.Config{
			Log: config.Log{
				LogOnline: config.LogOnline{
					Level:   *logLevel,
					LogFile: config.LogFile{Filename: *logFile},
				},
			},
			API: config.API{
				Addr: *pprofAddr,
			},
			EnableTrafficReplay: true,
		}
		cfg.TrafficReplay.AllowedDirs = *allowedDirs
		if err := cfg.TrafficReplay.Normalize(""); err != nil {
			return err
		}
		var inputPath, checkpointPath, resolvedOutput string
		if !*serviceMode {
			var err error
			inputPath, err = api.ResolveTrafficInputs(cfg.TrafficReplay.AllowedDirs, *input)
			if err != nil {
				return err
			}
			checkpointPath, err = api.ResolveTrafficPath(cfg.TrafficReplay.AllowedDirs, *checkPointFilePath)
			if err != nil {
				return err
			}
			resolvedOutput, err = api.ResolveTrafficPath(cfg.TrafficReplay.AllowedDirs, *outputPath)
			if err != nil {
				return err
			}
			if *dynamicInput && inputPath != "" {
				for _, part := range strings.Split(inputPath, ",") {
					if err = api.TrafficPathAllowed(cfg.TrafficReplay.AllowedDirs, filepath.Dir(part)); err != nil {
						return err
					}
				}
			}
		}
		cfg.Security.RedactInfoLog = redactLog
		lgMgr, lg, err := logger.NewLoggerManager(&cfg.Log)
		if err != nil {
			return err
		}
		cfgMgr := &nopConfigManager{cfg: cfg}
		memMgr := memory.NewMemManager(lg, cfgMgr)
		memMgr.Start(context.Background())
		healthMgr := health.NewManager(
			func() bool { return true },
			func() (bool, string) {
				reject, snapshot, threshold := memMgr.ShouldRejectNewConn()
				if !reject {
					return false, ""
				}
				return true, fmt.Sprintf("high memory usage (usage=%.4f, threshold=%.4f, used=%d, limit=%d, last_update=%s)",
					snapshot.Usage, threshold, snapshot.Used, snapshot.Limit, snapshot.UpdateTime.String())
			},
		)

		// create replay job manager
		hsHandler := backend.NewStaticHandshakeHandler(*addr)
		idMgr := id.NewIDManager()
		r := mgrrp.NewJobManager(lg, cfgMgr, &nopCertManager{}, idMgr, hsHandler, true)

		// start api server
		mgrs := api.Managers{
			CfgMgr:        cfgMgr,
			NsMgr:         nil,
			CertMgr:       cert.NewCertManager(),
			BackendReader: nil,
			ReplayJobMgr:  r,
			Health:        healthMgr,
		}
		var ready atomic.Bool
		ready.Store(true)
		apiServer, err := api.NewServer(cfg.API, lg.Named("api"), mgrs, nil, &ready)
		if err != nil {
			return err
		}

		// set up signal handler
		ctx, cancel := context.WithCancel(context.Background())
		closeCh := make(chan struct{})
		go func() {
			sc := make(chan os.Signal, 1)
			signal.Notify(sc,
				syscall.SIGINT,
				syscall.SIGTERM,
				syscall.SIGQUIT,
			)

			select {
			case <-sc:
				r.Stop(mgrrp.CancelConfig{Type: mgrrp.Replay})
			case <-ctx.Done():
			}

			close(closeCh)
		}()

		if *serviceMode {
			// In this case, we didn't start any replay job. Just need to wait for the signal to exit.
			<-closeCh
		} else {
			// start replay
			replayCfg := replay.ReplayConfig{
				Input:                  inputPath,
				Speed:                  *speed,
				Username:               *username,
				Password:               *password,
				Format:                 replaycmd.TrafficFormat(*format),
				ReadOnly:               *readonly,
				StartTime:              *startTime,
				CommandStartTime:       *cmdStartTime,
				CommandEndTime:         *cmdEndTime,
				IgnoreErrs:             *ignoreErrs,
				BufSize:                *bufSize,
				PSCloseStrategy:        replaycmd.PSCloseStrategy(*psCloseStrategy),
				DryRun:                 *dryRun,
				CheckPointFilePath:     checkpointPath,
				DynamicInput:           *dynamicInput,
				ReplayerCount:          *replayerCount,
				ReplayerIndex:          *replayerIndex,
				OutputPath:             resolvedOutput,
				FilterCommandWithRetry: *filterCommandWithRetry,
				UserAllowlist:          *userAllowlist,
				WaitOnEOF:              *waitOnEOF,
			}
			if err := r.StartReplay(replayCfg); err != nil {
				cancel()
				return err
			}
			r.Wait()
		}

		cancel()
		r.Close()
		_ = apiServer.Close()
		memMgr.Close()
		_ = lgMgr.Close()
		return nil
	}

	cmd.RunRootCommand(rootCmd)
}

var _ mgrrp.CertManager = &nopCertManager{}

type nopCertManager struct{}

func (c *nopCertManager) SQLTLS() *tls.Config {
	return nil
}

var _ api.ConfigManager = (*nopConfigManager)(nil)

type nopConfigManager struct {
	api.ConfigManager
	cfg *config.Config
}

func (n *nopConfigManager) GetConfig() *config.Config {
	return n.cfg
}
