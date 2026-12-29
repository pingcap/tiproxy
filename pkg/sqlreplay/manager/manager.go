// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package manager

import (
	"crypto/tls"
	"encoding/json"
	"slices"
	"sync"
	"time"

	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/errors"
	"github.com/pingcap/tiproxy/pkg/manager/id"
	"github.com/pingcap/tiproxy/pkg/proxy/backend"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/capture"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/replay"
	"github.com/siddontang/go/hack"
	"go.uber.org/zap"
)

const (
	maxJobHistoryCount         = 10
	connectTimeout             = 60 * time.Second
	dialTimeout                = 5 * time.Second
	defaultGracefulStopTimeout = 60 * time.Second
)

type CancelConfig struct {
	Type            JobType
	Graceful        bool
	GracefulTimeout time.Duration
}

type CertManager interface {
	SQLTLS() *tls.Config
}

type JobManager interface {
	StartCapture(capture.CaptureConfig) error
	StartReplay(replay.ReplayConfig) error
	GetCapture() capture.Capture
	Wait()
	Stop(CancelConfig) string
	Jobs() string
	Close()
}

var _ JobManager = (*jobManager)(nil)

type jobManager struct {
	mu sync.Mutex

	jobHistory         []Job
	capture            capture.Capture
	replay             replay.Replay
	hsHandler          backend.HandshakeHandler
	certManager        CertManager
	cfgGetter          config.ConfigGetter
	lg                 *zap.Logger
	isStandalonePlayer bool
}

func NewJobManager(lg *zap.Logger, cfgGetter config.ConfigGetter, certMgr CertManager, idMgr *id.IDManager, hsHandler backend.HandshakeHandler, isStandalonePlayer bool) *jobManager {
	return &jobManager{
		lg:                 lg,
		capture:            capture.NewCapture(lg.Named("capture")),
		replay:             replay.NewReplay(lg.Named("replay"), idMgr),
		hsHandler:          hsHandler,
		cfgGetter:          cfgGetter,
		certManager:        certMgr,
		isStandalonePlayer: isStandalonePlayer,
	}
}

func (jm *jobManager) updateProgress() {
	if len(jm.jobHistory) == 0 {
		return
	}
	job := jm.jobHistory[len(jm.jobHistory)-1]
	if job.IsRunning() {
		switch job.Type() {
		case Capture:
			progress, endTime, done, err := jm.capture.Progress()
			job.SetProgress(progress, endTime, done, err)
		case Replay:
			progress, endTime, curCmdTs, curCmdEndTs, done, err := jm.replay.Progress()
			job.SetProgress(progress, endTime, done, err)
			job.(*replayJob).lastCmdTs = curCmdTs
			job.(*replayJob).lastCmdEndTs = curCmdEndTs
		}
	}
}

func (jm *jobManager) runningJob() Job {
	if len(jm.jobHistory) == 0 {
		return nil
	}
	jm.updateProgress()
	job := jm.jobHistory[len(jm.jobHistory)-1]
	if job.IsRunning() {
		return job
	}
	return nil
}

func (jm *jobManager) allowedDirs() []string {
	if jm.cfgGetter == nil {
		return nil
	}
	current := jm.cfgGetter.GetConfig()
	if current == nil {
		return nil
	}
	return slices.Clone(current.TrafficReplay.AllowedDirs)
}

// jobAllowedDirs keeps an API snapshot when the caller already set one.
// A nil list is filled from the current config. An empty CLI snapshot stays nil
// so one-shot replay is not treated as a service allowlist.
func (jm *jobManager) jobAllowedDirs(current []string) []string {
	if current != nil {
		return current
	}
	dirs := jm.allowedDirs()
	if len(dirs) == 0 {
		return nil
	}
	return dirs
}

func (jm *jobManager) StartCapture(cfg capture.CaptureConfig) error {
	jm.mu.Lock()
	defer jm.mu.Unlock()

	running := jm.runningJob()
	if running != nil {
		return errors.Errorf("a job is running: %s", running.String())
	}
	cfg.AllowedDirs = jm.jobAllowedDirs(cfg.AllowedDirs)
	newJob := &captureJob{
		job: job{
			// cfg.StartTime may act as the job ID in a TiProxy cluster.
			startTime: cfg.StartTime,
		},
		cfg: cfg,
	}
	if err := jm.capture.Start(cfg); err != nil {
		jm.lg.Warn("start capture failed", zap.String("job", newJob.String()), zap.Error(err))
		return errors.Wrapf(err, "start capture failed")
	}
	jm.lg.Info("start capture", zap.String("job", newJob.String()))
	jm.addToHistory(newJob)
	return nil
}

func (jm *jobManager) StartReplay(cfg replay.ReplayConfig) error {
	jm.mu.Lock()
	defer jm.mu.Unlock()

	running := jm.runningJob()
	if running != nil {
		return errors.Errorf("a job is running: %s", running.String())
	}

	hsHandler := jm.hsHandler
	if cfg.Addr != "" {
		if !jm.isStandalonePlayer {
			return errors.Errorf("Addr is not allowed in replay config in a TiProxy node")
		}
		addr, err := replay.NormalizeAddr(cfg.Addr)
		if err != nil {
			return err
		}
		cfg.Addr = addr
		if !cfg.DryRun {
			hsHandler = backend.NewStaticHandshakeHandler(addr)
		}
	}

	cfg.ConfigGetter = jm.cfgGetter
	cfg.AllowedDirs = jm.jobAllowedDirs(cfg.AllowedDirs)
	newJob := &replayJob{
		job: job{
			// cfg.StartTime may act as the job ID in a TiProxy cluster.
			startTime: cfg.StartTime,
		},
		cfg: cfg,
	}
	current := jm.cfgGetter.GetConfig()
	// TODO: support update configs online
	err := jm.replay.Start(cfg, jm.certManager.SQLTLS(), hsHandler, &backend.BCConfig{
		ProxyProtocol:       current.Proxy.ProxyProtocol != "",
		RequireBackendTLS:   current.Security.RequireBackendTLS,
		GetBackendTLSConfig: jm.certManager.SQLTLS,
		HealthyKeepAlive:    current.Proxy.BackendHealthyKeepalive,
		UnhealthyKeepAlive:  current.Proxy.BackendUnhealthyKeepalive,
		ConnBufferSize:      current.Proxy.ConnBufferSize,
		DialTimeout:         dialTimeout,
		ConnectTimeout:      connectTimeout,
	})
	if err != nil {
		jm.lg.Warn("start replay failed", zap.String("job", newJob.String()), zap.Error(err))
		return errors.Wrapf(err, "start replay failed")
	}
	jm.addToHistory(newJob)
	return nil
}

func (jm *jobManager) addToHistory(newJob Job) {
	if len(jm.jobHistory) >= maxJobHistoryCount {
		copy(jm.jobHistory, jm.jobHistory[1:])
		jm.jobHistory[len(jm.jobHistory)-1] = newJob
	} else {
		jm.jobHistory = append(jm.jobHistory, newJob)
	}
}

func (jm *jobManager) GetCapture() capture.Capture {
	return jm.capture
}

func (jm *jobManager) Jobs() string {
	jm.mu.Lock()
	defer jm.mu.Unlock()

	jm.updateProgress()
	b, err := json.MarshalIndent(jm.jobHistory, "", "  ")
	if err != nil {
		return err.Error()
	}
	return hack.String(b)
}

// Wait waits for the running job to finish.
// As `Wait` is a blocking call, it'll not acquire the jobManager lock. For now it's only used in standalone player mode.
func (jm *jobManager) Wait() {
	job := jm.runningJob()
	if job == nil {
		return
	}
	switch job.Type() {
	case Capture:
		jm.capture.Wait()
	case Replay:
		jm.replay.Wait()
	}
}

func (jm *jobManager) Stop(cfg CancelConfig) string {
	// These variables are safe to access without lock.
	var (
		jobType JobType
		jobStr  string
		stopFn  func()
		errText string
	)

	func() {
		jm.mu.Lock()
		defer jm.mu.Unlock()

		if len(jm.jobHistory) == 0 {
			errText = "no job running"
			return
		}
		jm.updateProgress()
		job := jm.jobHistory[len(jm.jobHistory)-1]
		// Also allow to stop a job that is stopping.
		// For traffic replay, maybe this time it goes to non-graceful shutdown and it stopped immediately.
		if !(job.IsRunning() || job.IsStopping()) {
			errText = "no job running"
			return
		}
		if job.Type()&cfg.Type == 0 {
			errText = "no privilege to stop the job"
			return
		}

		switch job.Type() {
		case Capture:
			capture := jm.capture
			stopFn = func() { capture.Stop(errors.Errorf("manually stopped")) }
		case Replay:
			replay := jm.replay
			stopFn = func() { replay.Stop(errors.Errorf("manually stopped, graceful: %v", cfg.Graceful), cfg.Graceful) }
		}

		jobType = job.Type()
		jobStr = job.String()
	}()
	if errText != "" {
		return errText
	}

	if jobType == Replay && cfg.Graceful {
		timeout := cfg.GracefulTimeout
		if timeout <= 0 {
			timeout = defaultGracefulStopTimeout
		}
		done := make(chan struct{})
		go func() {
			stopFn()
			close(done)
		}()
		select {
		case <-done:
			jm.finishStop()
			return "stopped: " + jobStr
		case <-time.After(timeout):
			return "graceful cancel timeout after " + timeout.String()
		}
	}

	stopFn()
	jm.finishStop()
	return "stopped: " + jobStr
}

func (jm *jobManager) finishStop() {
	jm.mu.Lock()
	defer jm.mu.Unlock()

	jm.updateProgress()
}

func (jm *jobManager) Close() {
	jm.mu.Lock()
	defer jm.mu.Unlock()

	if jm.capture != nil {
		jm.capture.Close()
	}
	if jm.replay != nil {
		jm.replay.Close()
	}
}
