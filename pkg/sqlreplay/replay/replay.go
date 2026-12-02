// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package replay

import (
	"context"
	"crypto/tls"
	"io"
	"os"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

<<<<<<< HEAD
=======
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tiproxy/lib/config"
>>>>>>> b109b125 (*: Support security.redact-info-log to redact logs (#1438))
	"github.com/pingcap/tiproxy/lib/util/errors"
	"github.com/pingcap/tiproxy/pkg/manager/id"
	"github.com/pingcap/tiproxy/pkg/metrics"
	"github.com/pingcap/tiproxy/pkg/proxy/backend"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/cmd"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/conn"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/report"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/store"
	"github.com/pingcap/tiproxy/pkg/util/redact"
	"github.com/pingcap/tiproxy/pkg/util/waitgroup"
	"go.uber.org/zap"
)

const (
	// maxPendingExceptions is the maximum number of pending exceptions for all connections.
	maxPendingExceptions = 1024
	// slowDownThreshold is the threshold of pending commands to slow down. Following constants are tested with TPCC.
	slowDownThreshold = 1 << 18
	// slowDownFactor is the factor to slow down when there are too many pending commands.
	slowDownFactor = 100 * time.Nanosecond
	// abortThreshold is the threshold of pending commands to abort.
	abortThreshold = 1 << 21
	minSpeed       = 0.1
	maxSpeed       = 10.0
)

type Replay interface {
	// Start starts the replay
	Start(cfg ReplayConfig, backendTLSConfig *tls.Config, hsHandler backend.HandshakeHandler, bcConfig *backend.BCConfig) error
	// Stop stops the replay
	Stop(err error)
	// Progress returns the progress of the replay job
	Progress() (float64, time.Time, bool, error)
	// Close closes the replay
	Close()
}

type ReplayConfig struct {
	Input    string
	Username string
	Password string
	Speed    float64
	// the following fields are for testing
	reader            cmd.LineReader
	report            report.Report
	connCreator       conn.ConnCreator
	abortThreshold    int64
	slowDownThreshold int64
	slowDownFactor    time.Duration
}

func (cfg *ReplayConfig) Validate() error {
	if cfg.Input == "" {
		return errors.New("input is required")
	}
	st, err := os.Stat(cfg.Input)
	if err == nil {
		if !st.IsDir() {
			return errors.New("output should be a directory")
		}
	} else {
		return errors.WithStack(err)
	}
	if cfg.Username == "" {
		return errors.New("username is required")
	}
	if cfg.Speed == 0 {
		cfg.Speed = 1
	} else if cfg.Speed < minSpeed || cfg.Speed > maxSpeed {
		return errors.Errorf("speed should be between %f and %f", minSpeed, maxSpeed)
	}
	if cfg.abortThreshold == 0 {
		cfg.abortThreshold = abortThreshold
	}
	if cfg.slowDownThreshold == 0 {
		cfg.slowDownThreshold = slowDownThreshold
	}
	if cfg.slowDownFactor == 0 {
		cfg.slowDownFactor = slowDownFactor
	}
	return nil
}

type replay struct {
	sync.Mutex
	cfg              ReplayConfig
	meta             store.Meta
	replayStats      conn.ReplayStats
	idMgr            *id.IDManager
	exceptionCh      chan conn.Exception
	closeCh          chan uint64
	wg               waitgroup.WaitGroup
	cancel           context.CancelFunc
	connCreator      conn.ConnCreator
	report           report.Report
	err              error
	startTime        time.Time
	endTime          time.Time
	progress         float64
	decodedCmds      atomic.Uint64
	backendTLSConfig *tls.Config
	lg               *zap.Logger
}

func NewReplay(lg *zap.Logger, idMgr *id.IDManager) *replay {
	return &replay{
		lg:    lg,
		idMgr: idMgr,
	}
}

func (r *replay) Start(cfg ReplayConfig, backendTLSConfig *tls.Config, hsHandler backend.HandshakeHandler, bcConfig *backend.BCConfig) error {
	if err := cfg.Validate(); err != nil {
		return err
	}

	r.Lock()
	defer r.Unlock()
	r.cfg = cfg
	r.meta = *r.readMeta()
	r.startTime = time.Now()
	r.endTime = time.Time{}
	r.progress = 0
	r.decodedCmds.Store(0)
	r.err = nil
	r.replayStats.Reset()
	r.exceptionCh = make(chan conn.Exception, maxPendingExceptions)
	r.closeCh = make(chan uint64, maxPendingExceptions)
	hsHandler = NewHandshakeHandler(hsHandler)
	r.connCreator = cfg.connCreator
	if r.connCreator == nil {
		r.connCreator = func(connID uint64) conn.Conn {
			return conn.NewConn(r.lg.Named("conn"), r.cfg.Username, r.cfg.Password, backendTLSConfig, hsHandler, r.idMgr,
				connID, bcConfig, r.exceptionCh, r.closeCh, &r.replayStats)
		}
	}
	r.report = cfg.report
	if r.report == nil {
		backendConnCreator := func() conn.BackendConn {
			return conn.NewBackendConn(r.lg.Named("be"), r.idMgr.NewID(), hsHandler, bcConfig, backendTLSConfig, r.cfg.Username, r.cfg.Password)
		}
		r.report = report.NewReport(r.lg.Named("report"), r.exceptionCh, backendConnCreator)
	}

	childCtx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	if err := r.report.Start(childCtx, report.ReportConfig{
<<<<<<< HEAD
		TlsConfig: r.backendTLSConfig,
=======
		StartTime:    r.startTime,
		TlsConfig:    r.backendTLSConfig,
		ConfigGetter: r.cfg.ConfigGetter,
>>>>>>> b109b125 (*: Support security.redact-info-log to redact logs (#1438))
	}); err != nil {
		return err
	}
	r.wg.RunWithRecover(func() {
		r.readCommands(childCtx)
	}, nil, r.lg)
	return nil
}

func (r *replay) readCommands(ctx context.Context) {
	// cfg.reader is set in tests
	reader := r.cfg.reader
	if reader == nil {
		reader = store.NewLoader(r.lg.Named("loader"), store.LoaderCfg{
			Dir: r.cfg.Input,
		})
	}
	defer reader.Close()

	var captureStartTs, replayStartTs time.Time
	conns := make(map[uint64]conn.Conn) // both alive and dead connections
	connCount := 0                      // alive connection count
	var err error
	maxPendingCmds := int64(0)
	totalWaitTime := time.Duration(0)
	for ctx.Err() == nil {
		for hasCloseEvent := true; hasCloseEvent; {
			select {
			case id := <-r.closeCh:
				r.closeConn(id, conns, &connCount)
			default:
				hasCloseEvent = false
			}
		}

		command := &cmd.Command{}
		if err = command.Decode(reader); err != nil {
			if errors.Is(err, io.EOF) {
				r.lg.Info("replay reads EOF", zap.String("reader", reader.String()))
				err = nil
			}
			break
		}
		if captureStartTs.IsZero() {
			// first command
			captureStartTs = command.StartTs
			replayStartTs = time.Now()
		} else {
			pendingCmds := r.replayStats.PendingCmds.Load()
			if pendingCmds > maxPendingCmds {
				maxPendingCmds = pendingCmds
			}
			metrics.ReplayPendingCmdsGauge.Set(float64(pendingCmds))
			// If slowing down still doesn't help, abort the replay to avoid OOM.
			if pendingCmds > r.cfg.abortThreshold {
				err = errors.Errorf("too many pending commands, quit replay")
				r.lg.Error("too many pending commands, quit replay", zap.Int64("pending_cmds", pendingCmds))
				break
			}

			// Do not use calculate the wait time by the duration since last command because the go scheduler
			// may wait a little bit longer than expected, and then the difference becomes larger and larger.
			expectedInterval := command.StartTs.Sub(captureStartTs)
			if r.cfg.Speed != 1 {
				expectedInterval = time.Duration(float64(expectedInterval) / r.cfg.Speed)
			}
			expectedInterval = time.Until(replayStartTs.Add(expectedInterval))
			if expectedInterval < 0 {
				expectedInterval = 0
			}
			// If there are too many pending commands, slow it down to reduce memory usage.
			if pendingCmds > r.cfg.slowDownThreshold {
				extraWait := time.Duration(pendingCmds-r.cfg.slowDownThreshold) * r.cfg.slowDownFactor
				totalWaitTime += extraWait
				expectedInterval += extraWait
				metrics.ReplayWaitTime.Set(float64(totalWaitTime.Nanoseconds()))
			}
			if expectedInterval > time.Microsecond {
				select {
				case <-ctx.Done():
				case <-time.After(expectedInterval):
				}
			}
		}
		if ctx.Err() == nil {
			r.executeCmd(ctx, command, conns, &connCount)
		}
	}
	r.lg.Info("finished decoding commands, draining connections", zap.Int64("max_pending_cmds", maxPendingCmds),
		zap.Duration("total_wait_time", totalWaitTime), zap.Int("alive_conns", connCount))

	// Notify the connections that the commands are finished.
	for _, conn := range conns {
		if conn != nil && !reflect.ValueOf(conn).IsNil() {
			conn.Stop()
		}
	}

	// Wait until all connections are closed before logging the finished message.
	// Besides, drain all close events to avoid blocking connections at writing to channels.
	for connCount > 0 {
		id := <-r.closeCh
		r.closeConn(id, conns, &connCount)
	}
	r.stop(err)
}

func (r *replay) executeCmd(ctx context.Context, command *cmd.Command, conns map[uint64]conn.Conn, connCount *int) {
	conn, ok := conns[command.ConnID]
	if !ok {
		conn = r.connCreator(command.ConnID)
		conns[command.ConnID] = conn
		*connCount++
		r.wg.RunWithRecover(func() {
			conn.Run(ctx)
		}, nil, r.lg)
	}
	if conn != nil && !reflect.ValueOf(conn).IsNil() {
		conn.ExecuteCmd(command)
	}
	r.decodedCmds.Add(1)
}

func (r *replay) closeConn(connID uint64, conns map[uint64]conn.Conn, connCount *int) {
	// Keep the disconnected connections in the map to reject subsequent commands with the same connID,
	// but release memory as much as possible.
	if conn, ok := conns[connID]; ok && conn != nil && !reflect.ValueOf(conn).IsNil() {
		conns[connID] = nil
		*connCount--
	}
}

func (r *replay) Progress() (float64, time.Time, bool, error) {
	pendingCmds := r.replayStats.PendingCmds.Load()
	r.Lock()
	defer r.Unlock()
	if r.meta.Cmds > 0 {
		r.progress = float64(r.decodedCmds.Load()-uint64(pendingCmds)) / float64(r.meta.Cmds)
	}
	return r.progress, r.endTime, r.startTime.IsZero(), r.err
}

func (r *replay) readMeta() *store.Meta {
	m := new(store.Meta)
	if err := m.Read(r.cfg.Input); err != nil {
		r.lg.Error("read meta failed", zap.Error(err))
	}
	return m
}

<<<<<<< HEAD
=======
func (r *replay) reportLoop(ctx context.Context) {
	ticker := time.NewTicker(r.cfg.reportLogInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			fields := append(r.commonFields(), []zap.Field{
				zap.Int64("pending_cmds", r.replayStats.PendingCmds.Load()), // if too many, replay is slower than decode
				zap.Int("pending_exec_info", len(r.execInfoCh)),             // if too many, recording sql is slow
				zap.String("sys_memory", fmt.Sprintf("%.2fMB", float64(m.Sys)/1024/1024)),
			}...)
			r.lg.Info("replay progress", fields...)
		}
	}
}

// replayCheckpoint is a struct to serialize and save the current state of replay
// on disk, so that the following execution can resume from the saved state.
type replayCheckpoint struct {
	CurCmdTs    int64 `json:"cur_cmd_ts"`
	CurCmdEndTs int64 `json:"cur_cmd_end_ts"`
}

func (r *replay) saveCheckpointLoop(ctx context.Context) {
	ticker := time.NewTicker(checkpointSaveInterval)
	defer ticker.Stop()

	file, err := os.OpenFile(r.cfg.CheckPointFilePath, os.O_WRONLY|os.O_CREATE, 0644)
	if err != nil {
		r.lg.Error("open checkpoint file failed", zap.Error(err))
		return
	}
	defer file.Close()

	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			break
		case <-ticker.C:
			err = r.saveCheckpointToFile(file)
			if err != nil {
				r.lg.Error("save current checkpoint failed", zap.Error(err))
				// Add an interval here to avoid printing too many logs when error occurs.
				time.Sleep(stateSaveRetryInterval)
			}
		}
	}
	if err = r.saveCheckpointToFile(file); err != nil {
		r.lg.Error("save current state failed on close", zap.Error(err))
	}
}

func (r *replay) saveCheckpointToFile(file *os.File) error {
	state := r.fetchCurrentCheckpoint()
	err := file.Truncate(0)
	if err != nil {
		return errors.Wrapf(err, "truncate checkpoint file")
	}

	_, err = file.Seek(0, io.SeekStart)
	if err != nil {
		return errors.Wrapf(err, "seek checkpoint file")
	}

	err = json.NewEncoder(file).Encode(state)
	if err != nil {
		return errors.Wrapf(err, "save current checkpoint")
	}
	return nil
}

func (r *replay) fetchCurrentCheckpoint() replayCheckpoint {
	return replayCheckpoint{
		CurCmdTs:    r.replayStats.CurCmdTs.Load(),
		CurCmdEndTs: r.replayStats.CurCmdEndTs.Load(),
	}
}

func (r *replay) recordExecInfoLoop() {
	var lg *zap.Logger
	if len(r.cfg.OutputPath) > 0 {
		var err error
		lg, _, _, err = logger.BuildLogger(&config.Log{
			Encoder: "json",
			Simple:  true,
			LogOnline: config.LogOnline{
				LogFile: config.LogFile{
					Filename: r.cfg.OutputPath,
					MaxSize:  100,
				},
			},
		})
		if err != nil {
			r.lg.Error("build logger failed", zap.Error(err))
		}
	}

	// Iterate until the channel is closed, even if the context has been canceled.
	for info := range r.execInfoCh {
		if lg == nil {
			continue
		}
		var sql string
		redactMode := r.cfg.redactInfoLog()
		switch info.Command.Type {
		case pnet.ComStmtExecute:
			sql = redact.NormalizeSQL(info.Command.PreparedStmt, redactMode)
		case pnet.ComQuery:
			sql = redact.NormalizeSQL(hack.String(info.Command.Payload[1:]), redactMode)
		}
		if len(sql) == 0 {
			continue
		}
		lg.Info("exec info", zap.String("sql", sql),
			zap.String("db", info.Command.CurDB),
			zap.String("cost", strconv.FormatFloat(float64(info.CostTime)/1000000.0, 'f', 3, 64)),
			zap.String("ex_time", info.StartTime.Format(outputTimeFormat)))
	}
}

// stop is called when replaying commands fails or finishes, so no connection should be running.
>>>>>>> b109b125 (*: Support security.redact-info-log to redact logs (#1438))
func (r *replay) stop(err error) {
	r.Lock()
	defer r.Unlock()

	if r.cancel != nil {
		r.cancel()
		r.cancel = nil
	}
	r.endTime = time.Now()
	// decodedCmds - pendingCmds may be greater than replayedCmds because if a connection is closed unexpectedly,
	// the pending commands of that connection are discarded. We calculate the progress based on decodedCmds - pendingCmds.
	replayedCmds := r.replayStats.ReplayedCmds.Load()
	pendingCmds := r.replayStats.PendingCmds.Load()
	decodedCmds := r.decodedCmds.Load()
	if pendingCmds != 0 {
		r.lg.Warn("pending command count is not 0", zap.Int64("pending_cmds", pendingCmds))
	}
	fields := []zap.Field{
		zap.Time("start_time", r.startTime),
		zap.Time("end_time", r.endTime),
		zap.Uint64("decoded_cmds", decodedCmds),
		zap.Uint64("replayed_cmds", replayedCmds),
	}
	if r.meta.Cmds > 0 {
		r.progress = float64(decodedCmds) / float64(r.meta.Cmds)
		fields = append(fields, zap.Uint64("captured_cmds", r.meta.Cmds))
		fields = append(fields, zap.Float64("progress", r.progress))
	}
	if r.err == nil {
		r.err = err
	}
	if r.err != nil {
		fields = append(fields, zap.Error(r.err))
		r.lg.Error("replay failed", fields...)
	} else {
		r.lg.Info("replay finished", fields...)
	}
	r.startTime = time.Time{}
	metrics.ReplayPendingCmdsGauge.Set(0)
	metrics.ReplayWaitTime.Set(0)
}

func (r *replay) Stop(err error) {
	r.Lock()
	// already stopped
	if r.startTime.IsZero() {
		r.Unlock()
		return
	}
	r.err = err
	if r.cancel != nil {
		r.cancel()
		r.cancel = nil
	}
	r.Unlock()
	r.wg.Wait()
}

func (r *replay) Close() {
	r.Stop(errors.New("shutting down"))
}
