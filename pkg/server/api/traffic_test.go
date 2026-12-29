// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"crypto/tls"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pingcap/tiproxy/lib/cli"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/capture"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/cmd"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/manager"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/replay"
	"github.com/stretchr/testify/require"
)

func TestTraffic(t *testing.T) {
	server, doHTTP := createServer(t)
	cfg := server.mgr.CfgMgr.GetConfig()
	cfg.EnableTrafficReplay = true
	captureRoot := t.TempDir()
	replayRoot := t.TempDir()
	cfg.TrafficReplay.AllowedDirs = []string{captureRoot, replayRoot}
	mgr := server.mgr.ReplayJobMgr.(*mockReplayJobManager)
	captureDir, err := ResolveTrafficPath(cfg.TrafficReplay.AllowedDirs, filepath.Join(captureRoot, "capture"))
	require.NoError(t, err)
	replayDir, err := ResolveTrafficPath(cfg.TrafficReplay.AllowedDirs, filepath.Join(replayRoot, "replay"))
	require.NoError(t, err)

	// parse duration error
	doHTTP(t, http.MethodPost, "/api/traffic/capture", httpOpts{
		reader: cli.GetFormReader(map[string]string{"output": filepath.Join(captureRoot, "capture"), "duration": "10"}),
		header: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
	}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusBadRequest, r.StatusCode)
		all, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, "time: missing unit in duration \"10\"", string(all))
	})
	// parse start time error
	doHTTP(t, http.MethodPost, "/api/traffic/capture", httpOpts{
		reader: cli.GetFormReader(map[string]string{"output": filepath.Join(captureRoot, "capture"), "duration": "1h", "start-time": "2023-01-01"}),
		header: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
	}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusBadRequest, r.StatusCode)
		all, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Contains(t, string(all), "cannot parse \"\" as \"T\"")
	})
	// capture succeeds
	doHTTP(t, http.MethodPost, "/api/traffic/capture", httpOpts{
		reader: cli.GetFormReader(map[string]string{"output": filepath.Join(captureRoot, "capture"), "duration": "1h"}),
		header: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
	}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusOK, r.StatusCode)
		all, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, "capture started", string(all))
		require.Equal(t, "capture", mgr.curJob)
		startTime := mgr.captureCfg.StartTime
		require.False(t, startTime.IsZero())
		require.Equal(t, capture.CaptureConfig{Duration: time.Hour, Output: captureDir, Compress: true, StartTime: startTime, AllowedDirs: []string{captureRoot, replayRoot}}, mgr.captureCfg)
	})
	// cancel succeeds
	doHTTP(t, http.MethodPost, "/api/traffic/cancel", httpOpts{}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusOK, r.StatusCode)
		all, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, "stopped", string(all))
		require.Equal(t, "", mgr.curJob)
	})
	// capture succeeds with more options
	doHTTP(t, http.MethodPost, "/api/traffic/capture", httpOpts{
		reader: cli.GetFormReader(map[string]string{"output": filepath.Join(captureRoot, "capture"), "duration": "1h", "encrypt-method": "aes256-ctr",
			"compress": "false", "start-time": time.Now().Format(time.RFC3339)}),
		header: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
	}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusOK, r.StatusCode)
		all, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, "capture started", string(all))
		require.Equal(t, "capture", mgr.curJob)
		require.Equal(t, capture.CaptureConfig{Duration: time.Hour, Output: captureDir, EncryptionMethod: "aes256-ctr", Compress: false,
			StartTime: mgr.captureCfg.StartTime, AllowedDirs: []string{captureRoot, replayRoot}}, mgr.captureCfg)
	})
	// job is running error
	doHTTP(t, http.MethodPost, "/api/traffic/replay", httpOpts{
		reader: cli.GetFormReader(map[string]string{"input": filepath.Join(replayRoot, "replay")}),
		header: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
	}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusInternalServerError, r.StatusCode)
		all, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, "job is running", string(all))
	})
	cancelJob(t, doHTTP)
	// parse speed error
	doHTTP(t, http.MethodPost, "/api/traffic/replay", httpOpts{
		reader: cli.GetFormReader(map[string]string{"input": filepath.Join(replayRoot, "replay"), "speed": "abc"}),
		header: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
	}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusBadRequest, r.StatusCode)
		all, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, "strconv.ParseFloat: parsing \"abc\": invalid syntax", string(all))
	})
	// replay succeeds
	doHTTP(t, http.MethodPost, "/api/traffic/replay", httpOpts{
		reader: cli.GetFormReader(map[string]string{"input": filepath.Join(replayRoot, "replay"), "speed": "2.0", "username": "u1", "password": "p1", "user-allowlist": " Root, APP "}),
		header: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
	}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusOK, r.StatusCode)
		all, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, "replay started", string(all))
		require.Equal(t, "replay", mgr.curJob)
		startTime := mgr.replayCfg.StartTime
		require.False(t, startTime.IsZero())
		require.Equal(t, replay.ReplayConfig{Input: replayDir, Username: "u1", Password: "p1", Speed: 2.0, StartTime: startTime, PSCloseStrategy: cmd.PSCloseStrategyDirected, UserAllowlist: []string{"root", "app"}, AllowedDirs: []string{captureRoot, replayRoot}}, mgr.replayCfg)
	})
	// show succeeds
	doHTTP(t, http.MethodGet, "/api/traffic/show", httpOpts{}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusOK, r.StatusCode)
		all, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, "replay", string(all))
	})
	// gracefully cancel succeeds
	doHTTP(t, http.MethodPost, "/api/traffic/cancel", httpOpts{
		reader: cli.GetFormReader(map[string]string{"type": "replay", "graceful": "true"}),
		header: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
	}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusOK, r.StatusCode)
		all, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, "stopped", string(all))
		require.Equal(t, "", mgr.curJob)
		require.Equal(t, manager.CancelConfig{Type: manager.Replay, Graceful: true}, mgr.cancelCfg)
	})
}

func TestTrafficPathRejected(t *testing.T) {
	server, doHTTP := createServer(t)
	cfg := server.mgr.CfgMgr.GetConfig()
	cfg.EnableTrafficReplay = true
	root := t.TempDir()
	other := t.TempDir()
	cfg.TrafficReplay.AllowedDirs = []string{root, other}
	outside := t.TempDir()
	require.NoError(t, os.Symlink(outside, filepath.Join(root, "escape")))
	mgr := server.mgr.ReplayJobMgr.(*mockReplayJobManager)

	for _, output := range []string{filepath.Join(outside, "traffic"), "capture", "../etc/passwd", "s3://bucket/sql", filepath.Join(root, "escape", "secret")} {
		doHTTP(t, http.MethodPost, "/api/traffic/capture", httpOpts{
			reader: cli.GetFormReader(map[string]string{"output": output, "duration": "1h"}),
			header: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
		}, func(t *testing.T, r *http.Response) {
			require.Equal(t, http.StatusBadRequest, r.StatusCode)
			all, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			require.Equal(t, ErrTrafficPath.Error(), string(all))
			require.Empty(t, mgr.curJob)
		})
	}

	checkpoint, err := ResolveTrafficPath(cfg.TrafficReplay.AllowedDirs, filepath.Join(root, "ckpt"))
	require.NoError(t, err)
	outputLog, err := ResolveTrafficPath(cfg.TrafficReplay.AllowedDirs, filepath.Join(other, "replay.log"))
	require.NoError(t, err)
	input, err := ResolveTrafficPath(cfg.TrafficReplay.AllowedDirs, filepath.Join(root, "in"))
	require.NoError(t, err)
	doHTTP(t, http.MethodPost, "/api/traffic/replay", httpOpts{
		reader: cli.GetFormReader(map[string]string{
			"input":          filepath.Join(root, "in"),
			"username":       "u1",
			"checkpointpath": filepath.Join(root, "ckpt"),
			"outputpath":     filepath.Join(other, "replay.log"),
			"dryrun":         "true",
		}),
		header: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
	}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusOK, r.StatusCode)
		require.Equal(t, replay.ReplayConfig{
			Input:              input,
			Username:           "u1",
			CheckPointFilePath: checkpoint,
			OutputPath:         outputLog,
			DryRun:             true,
			PSCloseStrategy:    cmd.PSCloseStrategyDirected,
			StartTime:          mgr.replayCfg.StartTime,
			AllowedDirs:        []string{root, other},
		}, mgr.replayCfg)
	})
}

func TestTrafficDynamicInputStaysInAllowedDir(t *testing.T) {
	server, doHTTP := createServer(t)
	cfg := server.mgr.CfgMgr.GetConfig()
	cfg.EnableTrafficReplay = true
	root := t.TempDir()
	cfg.TrafficReplay.AllowedDirs = []string{root}
	mgr := server.mgr.ReplayJobMgr.(*mockReplayJobManager)

	doHTTP(t, http.MethodPost, "/api/traffic/replay", httpOpts{
		reader: cli.GetFormReader(map[string]string{
			"input":        root,
			"username":     "u1",
			"dynamicinput": "true",
			"dryrun":       "true",
		}),
		header: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
	}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusBadRequest, r.StatusCode)
		all, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, ErrTrafficPath.Error(), string(all))
		require.Empty(t, mgr.curJob)
	})

	raw := filepath.Join(root, "10.0.0.1:4000", "job")
	input, err := ResolveTrafficPath(cfg.TrafficReplay.AllowedDirs, raw)
	require.NoError(t, err)
	doHTTP(t, http.MethodPost, "/api/traffic/replay", httpOpts{
		reader: cli.GetFormReader(map[string]string{
			"input":        raw,
			"username":     "u1",
			"dynamicinput": "true",
			"dryrun":       "true",
		}),
		header: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
	}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusOK, r.StatusCode)
		require.Equal(t, input, mgr.replayCfg.Input)
		require.True(t, mgr.replayCfg.DynamicInput)
	})
}

func TestReplayPasswordTransportOK(t *testing.T) {
	require.True(t, replayPasswordTransportOK(&http.Request{RemoteAddr: "127.0.0.1:3080"}))
	require.True(t, replayPasswordTransportOK(&http.Request{RemoteAddr: "[::1]:3080"}))
	require.False(t, replayPasswordTransportOK(&http.Request{RemoteAddr: "192.0.2.1:3080"}))
	require.True(t, replayPasswordTransportOK(&http.Request{
		RemoteAddr: "192.0.2.1:3080",
		TLS:        &tls.ConnectionState{},
	}))
}

func cancelJob(t *testing.T, doHTTP doHTTPFunc) {
	doHTTP(t, http.MethodPost, "/api/traffic/cancel", httpOpts{}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusOK, r.StatusCode)
	})
}

func TestTrafficReplayRejectsInvalidAddr(t *testing.T) {
	server, doHTTP := createServer(t)
	cfg := server.mgr.CfgMgr.GetConfig()
	cfg.EnableTrafficReplay = true
	root := t.TempDir()
	cfg.TrafficReplay.AllowedDirs = []string{root}
	mgr := server.mgr.ReplayJobMgr.(*mockReplayJobManager)

	postReplay := func(addr string, check func(*testing.T, *http.Response)) {
		doHTTP(t, http.MethodPost, "/api/traffic/replay", httpOpts{
			reader: cli.GetFormReader(map[string]string{"input": root, "addr": addr, "dryrun": "true"}),
			header: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
		}, check)
	}
	for _, addr := range []string{"   ", "not-a-host-port", "db/test:4000", ":4000", "127.0.0.1:0"} {
		postReplay(addr, func(t *testing.T, r *http.Response) {
			require.Equal(t, http.StatusBadRequest, r.StatusCode)
			all, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			require.Contains(t, string(all), "invalid addr")
			require.Empty(t, mgr.curJob)
		})
	}

	postReplay(" 127.0.0.1:4000 ", func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusOK, r.StatusCode)
		require.Equal(t, "127.0.0.1:4000", mgr.replayCfg.Addr)
	})
}

func TestDisableTrafficReplay(t *testing.T) {
	server, doHTTP := createServer(t)
	server.mgr.CfgMgr.GetConfig().EnableTrafficReplay = false

	doHTTP(t, http.MethodPost, "/api/traffic/capture", httpOpts{
		reader: cli.GetFormReader(map[string]string{"output": "/tmp", "duration": "1h"}),
		header: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
	}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusBadRequest, r.StatusCode)
		all, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, "traffic capture is disabled", string(all))
	})
	doHTTP(t, http.MethodPost, "/api/traffic/replay", httpOpts{
		reader: cli.GetFormReader(map[string]string{"input": "/tmp"}),
		header: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
	}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusBadRequest, r.StatusCode)
		all, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, "traffic replay is disabled", string(all))
	})
	doHTTP(t, http.MethodPost, "/api/traffic/cancel", httpOpts{}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusBadRequest, r.StatusCode)
		all, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, "traffic cancel is disabled", string(all))
	})
	doHTTP(t, http.MethodGet, "/api/traffic/show", httpOpts{}, func(t *testing.T, r *http.Response) {
		require.Equal(t, http.StatusBadRequest, r.StatusCode)
		all, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, "traffic show is disabled", string(all))
	})
}

var _ manager.JobManager = (*mockReplayJobManager)(nil)

type mockReplayJobManager struct {
	curJob     string
	captureCfg capture.CaptureConfig
	replayCfg  replay.ReplayConfig
	cancelCfg  manager.CancelConfig
}

func (m *mockReplayJobManager) Close() {
}

func (m *mockReplayJobManager) GetCapture() capture.Capture {
	return nil
}

func (m *mockReplayJobManager) Jobs() string {
	return m.curJob
}

func (m *mockReplayJobManager) StartCapture(captureCfg capture.CaptureConfig) error {
	if m.curJob != "" {
		return errors.New("job is running")
	}
	m.captureCfg = captureCfg
	m.curJob = "capture"
	return nil
}

func (m *mockReplayJobManager) StartReplay(replayCfg replay.ReplayConfig) error {
	if m.curJob != "" {
		return errors.New("job is running")
	}
	m.replayCfg = replayCfg
	m.curJob = "replay"
	return nil
}

func (m *mockReplayJobManager) Wait() {
}

func (m *mockReplayJobManager) Stop(cancelCfg manager.CancelConfig) string {
	m.curJob = ""
	m.cancelCfg = cancelCfg
	return "stopped"
}
