// Copyright 2025 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"os"
	"os/signal"
	"strconv"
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

	addr := rootCmd.PersistentFlags().String("addr", "127.0.0.1:4000", "default downstream host:port for replay jobs")
	input := rootCmd.PersistentFlags().String("input", "", "directory for traffic files")
	speed := rootCmd.PersistentFlags().Float64("speed", 1, "replay speed")
	username := rootCmd.PersistentFlags().String("username", "root", "the username to connect to TiDB for replay")
	password := rootCmd.PersistentFlags().String("password", "", "the password to connect to TiDB for replay; visible to other local processes")
	passwordFile := rootCmd.PersistentFlags().String("password-file", "", "file containing the password to connect to TiDB for replay")
	readonly := rootCmd.PersistentFlags().Bool("read-only", false, "only replay read-only queries, default is false")
	format := rootCmd.PersistentFlags().String("format", "", "the format of traffic files")
	logFile := rootCmd.PersistentFlags().String("log-file", "", "the output log file")
	cmdStartTime := rootCmd.PersistentFlags().Time("command-start-time", time.Time{}, []string{time.RFC3339, time.RFC3339Nano}, "the start time to replay the traffic, format is RFC3339. The command before this start time will be ignored.")
	cmdEndTime := rootCmd.PersistentFlags().Time("command-end-time", time.Time{}, []string{time.RFC3339, time.RFC3339Nano}, "the end time to replay the traffic, format is RFC3339. The command whose end ts is before this end time will be ignored.")
	ignoreErrs := rootCmd.PersistentFlags().Bool("ignore-errs", false, "ignore errors when replaying")
	bufSize := rootCmd.PersistentFlags().Int("bufsize", 100000, "the size of buffer for reordering commands from audit files. 0 means no buffering.")
	pprofAddr := rootCmd.PersistentFlags().String("pprof-addr", "", "listen address for the HTTP API and pprof, e.g. 127.0.0.1:6060")
	psCloseStrategy := rootCmd.PersistentFlags().String("ps-close", "directed", "the strategy to close prepared statements. Supported values: directed (close when the original prepared statement closed), always (close the prepared statement right after it's executed), never (never close prepared statements). Default is directed.")
	dryRun := rootCmd.PersistentFlags().Bool("dry-run", false, "dry run, don't connect to TiDB")
	checkPointFilePath := rootCmd.PersistentFlags().String("checkpoint-path", "", "the file path to store replay checkpoint information. If the file exists and not empty, the internal state will be loaded from the file to resume replaying.")
	dynamicInput := rootCmd.PersistentFlags().Bool("dynamic-input", false, "enable dynamic input mode, which watches the input directory for new traffic folders and replays them automatically.")
	replayerCount := rootCmd.PersistentFlags().Uint64("replayer-count", 1, "the total number of replayer instances running concurrently. Used only when dynamic-input is enabled.")
	replayerIndex := rootCmd.PersistentFlags().Uint64("replayer-index", 0, "the index of this replayer instance. Used only when dynamic-input is enabled.")
	outputPath := rootCmd.PersistentFlags().String("output-path", "", "the file path to store replayed sql. Empty indicates do not output replayed sql.")
	serviceMode := rootCmd.PersistentFlags().Bool("service-mode", false, "run replayer in service mode")
	allowedDirs := rootCmd.PersistentFlags().StringSlice("allowed-dirs", nil, "absolute local directories the service-mode traffic API may read and write (repeat or comma-separate, default none)")
	logLevel := rootCmd.PersistentFlags().String("log-level", "info", "the log level: debug, info, warn, error, dpanic, panic, fatal")
	startTime := rootCmd.PersistentFlags().Time("start-time", time.Now(), []string{time.RFC3339, time.RFC3339Nano}, "the time to start the replay. Format is RFC3339. Default is the current time.")
	filterCommandWithRetry := rootCmd.PersistentFlags().Bool("filter-command-with-retry", false, "filter out commands that are retries according to the audit log.")
	userAllowlist := rootCmd.PersistentFlags().StringSlice("user-allowlist", nil, "for audit log format only: USER values to replay (case-insensitive, normalized to lowercase); if set, lines whose [USER=...] is not listed are skipped (repeat flag or use comma-separated values).")
	waitOnEOF := rootCmd.PersistentFlags().Bool("wait-on-eof", false, "wait for the next file when all the files are read.")
	redactInfoLog := rootCmd.PersistentFlags().String("redact-info-log", "true", "redact sensitive information in traffic replay report tables: true, false, or marker")

	rootCmd.RunE = func(cmd *cobra.Command, _ []string) error {
		downstreamAddr, err := replay.NormalizeAddr(*addr)
		if err != nil {
			return fmt.Errorf("--addr: %w", err)
		}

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
		if *serviceMode {
			cfg.TrafficReplay.AllowedDirs = *allowedDirs
			if err := cfg.TrafficReplay.Normalize(""); err != nil {
				return fmt.Errorf("--allowed-dirs: %w", err)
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
		var hsHandler backend.HandshakeHandler
		if *serviceMode || !*dryRun {
			hsHandler = backend.NewStaticHandshakeHandler(downstreamAddr)
		}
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
			replayPassword, err := resolveReplayPassword(cmd, *password, *passwordFile)
			if err != nil {
				cancel()
				return err
			}
			// start replay
			replayCfg := replay.ReplayConfig{
				Input:                  *input,
				Speed:                  *speed,
				Username:               *username,
				Password:               replayPassword,
				Format:                 replaycmd.TrafficFormat(*format),
				ReadOnly:               *readonly,
				StartTime:              *startTime,
				CommandStartTime:       *cmdStartTime,
				CommandEndTime:         *cmdEndTime,
				IgnoreErrs:             *ignoreErrs,
				BufSize:                *bufSize,
				PSCloseStrategy:        replaycmd.PSCloseStrategy(*psCloseStrategy),
				DryRun:                 *dryRun,
				CheckPointFilePath:     *checkPointFilePath,
				DynamicInput:           *dynamicInput,
				ReplayerCount:          *replayerCount,
				ReplayerIndex:          *replayerIndex,
				OutputPath:             *outputPath,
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
