// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package replay

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/errors"
	"github.com/pingcap/tiproxy/lib/util/logger"
	"github.com/pingcap/tiproxy/pkg/manager/id"
	"github.com/pingcap/tiproxy/pkg/metrics"
	"github.com/pingcap/tiproxy/pkg/proxy/backend"
	pnet "github.com/pingcap/tiproxy/pkg/proxy/net"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/cmd"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/conn"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/report"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/store"
	"github.com/pingcap/tiproxy/pkg/util/redact"
	"github.com/pingcap/tiproxy/pkg/util/waitgroup"
	"github.com/siddontang/go/hack"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

const (
	// maxPendingExceptions is the maximum number of pending exceptions for all connections.
	maxPendingExceptions = 1024
	// maxPendingCloseRequests is the maximum number of pending connection close requests.
	// Make it big enough in case all the connections are closed all at once.
	maxPendingCloseRequests = 1 << 16
	// maxPendingExecInfo is the maximum number of pending exec info for all connections.
	maxPendingExecInfo = 1 << 16
	// slowDownThreshold is the threshold of pending commands to slow down. Following constants are tested with TPCC.
	slowDownThreshold = 1 << 18
	// slowDownFactor is the factor to slow down when there are too many pending commands.
	slowDownFactor = 100 * time.Nanosecond
	// abortThreshold is the threshold of pending commands to abort.
	abortThreshold = 1 << 21
	minSpeed       = 0.1
	maxSpeed       = 10.0
	// maxBufSize caps the reorder channel. Each slot is a pointer, so this stays
	// within tens of megabytes. 0 disables buffering.
	maxBufSize        = 10_000_000
	reportLogInterval = 10 * time.Second

	checkpointSaveInterval = 100 * time.Millisecond
	stateSaveRetryInterval = 10 * time.Second

	outputTimeFormat = "20060102 15:04:05.999"
)

var (
	// chanBufForEachDecoder is the buffer size for each reader's channel. If it's set to -1,
	// it'll use synchronized implementation for each reader.
	chanBufForEachDecoder = 64
	errTrafficMetaMissing = errors.New("traffic meta is missing")
)

type Replay interface {
	// Start starts the replay
	Start(cfg ReplayConfig, backendTLSConfig *tls.Config, hsHandler backend.HandshakeHandler, bcConfig *backend.BCConfig) error
	// Wait for the job done.
	Wait()
	// Stop stops the replay
	Stop(err error, graceful bool)
	// Progress returns the progress of the replay job
	Progress() (float64, time.Time, time.Time, time.Time, bool, error)
	// Close closes the replay
	Close()
}

type replay struct {
	sync.Mutex
	cfg              ReplayConfig
	meta             store.Meta
	trafficFiles     map[string]int64
	storages         []storeapi.Storage
	replayStats      conn.ReplayStats
	dedup            *cmd.DeDup
	idMgr            *id.IDManager
	exceptionCh      chan conn.Exception
	closeConnCh      chan uint64
	execInfoCh       chan conn.ExecInfo
	fileExecTracker  *fileExecTracker
	decodeCtx        context.Context
	decodeCancel     context.CancelFunc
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
	err := cfg.LoadFromCheckpoint()
	if err != nil {
		return err
	}
	storages, err := cfg.Validate()
	if err != nil {
		for _, s := range storages {
			s.Close()
		}
		return err
	}

	r.lg.Info("start replay", zap.Any("config", cfg))
	r.Lock()
	defer r.Unlock()
	r.cfg = cfg
	r.storages = storages
	r.startTime = cfg.StartTime
	r.endTime = time.Time{}
	r.progress = 0
	r.decodedCmds.Store(0)
	r.err = nil
	r.replayStats = conn.ReplayStats{}
	r.dedup = cmd.NewDeDup()
	r.exceptionCh = make(chan conn.Exception, maxPendingExceptions)
	r.closeConnCh = make(chan uint64, maxPendingCloseRequests)
	r.execInfoCh = make(chan conn.ExecInfo, maxPendingExecInfo)
	r.fileExecTracker = newFileExecTracker(r.lg)
	if err := r.loadTrafficMeta(); err != nil {
		closeStorages(storages)
		r.storages = nil
		return err
	}

	hsHandler = NewHandshakeHandler(hsHandler)
	r.connCreator = cfg.connCreator
	if r.connCreator == nil {
		if cfg.DryRun {
			r.connCreator = func(connID uint64, _ uint64) conn.Conn {
				return &nopConn{
					connID:     connID,
					closeCh:    r.closeConnCh,
					execInfoCh: r.execInfoCh,
					onCmdDone:  r.fileExecTracker.onExecuted,
					stats:      &r.replayStats,
				}
			}
		} else {
			r.connCreator = func(connID uint64, upstreamConnID uint64) conn.Conn {
				return conn.NewConn(r.lg.Named("conn"), conn.ConnOpts{
					Username:         r.cfg.Username,
					Password:         r.cfg.Password,
					BackendTLSConfig: backendTLSConfig,
					HsHandler:        hsHandler,
					IdMgr:            r.idMgr,
					ConnID:           connID,
					UpstreamConnID:   upstreamConnID,
					BcConfig:         bcConfig,
					ExceptionCh:      r.exceptionCh,
					CloseCh:          r.closeConnCh,
					ExecInfoCh:       r.execInfoCh,
					OnCmdDone:        r.fileExecTracker.onExecuted,
					ReplayStats:      &r.replayStats,
					Readonly:         cfg.ReadOnly,
				})
			}
		}
	}
	r.report = cfg.report
	if r.report == nil {
		if cfg.DryRun || cfg.ReadOnly {
			r.report = &nopReport{exceptionCh: r.exceptionCh}
		} else {
			backendConnCreator := func() conn.BackendConn {
				return conn.NewBackendConn(r.lg.Named("be"), r.idMgr.NewID(), hsHandler, bcConfig, backendTLSConfig, r.cfg.Username, r.cfg.Password)
			}
			r.report = report.NewReport(r.lg.Named("report"), r.exceptionCh, backendConnCreator)
		}
	}

	childCtx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	// Cancel decoding on graceful stop without shutting down execution.
	r.decodeCtx, r.decodeCancel = context.WithCancel(childCtx)
	if err := r.report.Start(childCtx, report.ReportConfig{
		StartTime:    r.startTime,
		TlsConfig:    r.backendTLSConfig,
		ConfigGetter: r.cfg.ConfigGetter,
	}); err != nil {
		return err
	}
	r.wg.RunWithRecover(func() {
		r.readCommands(r.decodeCtx, childCtx)
	}, nil, r.lg)
	r.wg.RunWithRecover(func() {
		r.reportLoop(childCtx)
	}, nil, r.lg)
	if len(r.cfg.CheckPointFilePath) > 0 {
		r.wg.RunWithRecover(func() {
			r.saveCheckpointLoop(childCtx)
		}, nil, r.lg)
	}
	r.wg.RunWithRecover(func() {
		r.recordExecInfoLoop()
	}, nil, r.lg)
	return nil
}

// waitUntilStartTime waits until the configured start time and returns whether the replay has stopped
func (r *replay) waitUntilStartTime(ctx context.Context) bool {
	waitDuration := time.Until(r.cfg.StartTime)
	if waitDuration > 0 {
		r.lg.Info("wait until the specified time to start replaying", zap.Time("until", r.cfg.StartTime),
			zap.Duration("duration", waitDuration))
		select {
		case <-ctx.Done():
			return true
		case <-time.After(waitDuration):
			return false
		}
	}

	return false
}

func (r *replay) readCommands(decodeCtx context.Context, execCtx context.Context) {
	if r.waitUntilStartTime(decodeCtx) {
		r.stop(nil)
		return
	}

	var decoder decoder
	var err error

	if !r.cfg.DynamicInput {
		// cfg.readers is set in tests
		readers, err := r.constructReaders()
		if err != nil {
			r.stop(err)
			return
		}
		defer func() {
			for _, r := range readers {
				r.Close()
			}
		}()
		decoder, err = r.constructStaticDecoder(decodeCtx, readers)
		if err != nil {
			r.stop(err)
			return
		}
	} else {
		decoder, err = r.constructDynamicDecoder(decodeCtx)
		if err != nil {
			r.stop(err)
			return
		}
	}

	var captureStartTs, replayStartTs time.Time
	conns := make(map[uint64]conn.Conn) // both alive and dead connections
	connCount := 0                      // alive connection count
	maxPendingCmds := int64(0)
	extraWaitTime := time.Duration(0)
	stopDecoding := false
	for execCtx.Err() == nil && decodeCtx.Err() == nil {
		for hasCloseEvent := true; hasCloseEvent; {
			select {
			case id := <-r.closeConnCh:
				r.closeConn(id, conns, &connCount)
			default:
				hasCloseEvent = false
			}
		}

		var command *cmd.Command
		if command, err = decoder.Decode(); err != nil {
			if errors.Is(err, io.EOF) {
				r.lg.Info("replay reads EOF")
				err = nil
				break
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				err = nil
				break
			}
			if r.cfg.IgnoreErrs && !errors.Is(err, store.ErrReadTraffic) {
				r.lg.Error("failed to decode command", zap.Error(err))
				err = nil
				continue
			} else {
				r.lg.Info("decode failed, stop", zap.Error(err))
				break
			}
		}
		r.replayStats.CurCmdTs.Store(command.StartTs.UnixNano())
		if !command.EndTs.IsZero() {
			r.replayStats.CurCmdEndTs.Store(command.EndTs.UnixNano())
		} else {
			// fallback to StartTs if EndTs is not available.
			r.replayStats.CurCmdEndTs.Store(command.StartTs.UnixNano())
		}
		if captureStartTs.IsZero() {
			// first command
			captureStartTs = command.StartTs
			replayStartTs = time.Now()
			r.replayStats.ReplayStartTs.Store(replayStartTs.UnixNano())
			r.replayStats.FirstCmdTs.Store(command.StartTs.UnixNano())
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

			// Do not calculate the wait time by the duration since last command because the go scheduler
			// may wait a little bit longer than expected, and then the difference becomes larger and larger.
			expectedInterval := command.StartTs.Sub(captureStartTs)
			if r.cfg.Speed != 1 {
				expectedInterval = time.Duration(float64(expectedInterval) / r.cfg.Speed)
			}
			expectedInterval = max(time.Until(replayStartTs.Add(expectedInterval)), 0)
			// If there are too many pending commands, slow it down to reduce memory usage.
			if pendingCmds > r.cfg.slowDownThreshold {
				extraWait := time.Duration(pendingCmds-r.cfg.slowDownThreshold) * r.cfg.slowDownFactor
				extraWaitTime += extraWait
				expectedInterval += extraWait
				metrics.ReplayWaitTime.Set(float64(extraWaitTime.Nanoseconds()))
				r.replayStats.ExtraWaitTime.Store(extraWaitTime.Nanoseconds())
			}
			if expectedInterval > time.Microsecond {
				r.replayStats.TotalWaitTime.Add(expectedInterval.Nanoseconds())
				select {
				case <-execCtx.Done():
					err = execCtx.Err()
					break
				case <-time.After(expectedInterval):
				case <-decodeCtx.Done():
					stopDecoding = true
				}
			}
		}
		if execCtx.Err() == nil {
			r.executeCmd(execCtx, command, conns, &connCount)
		}
		if stopDecoding {
			break
		}
	}
	r.lg.Info("finished decoding commands, draining connections", zap.Int64("max_pending_cmds", maxPendingCmds),
		zap.Duration("extra_wait_time", extraWaitTime),
		zap.Int("alive_conns", connCount),
		zap.Time("last_cmd_start_ts", time.Unix(0, r.replayStats.CurCmdTs.Load())),
		zap.Time("last_cmd_end_ts", time.Unix(0, r.replayStats.CurCmdEndTs.Load())),
		zap.Error(err),
		zap.NamedError("ctx_err", decodeCtx.Err()))

	// Notify the connections that the commands are finished.
	for _, conn := range conns {
		if conn != nil && !reflect.ValueOf(conn).IsNil() {
			conn.Stop()
		}
		// Avoid the channel to be full.
		for closed := true; closed; {
			closed = false
			select {
			case id := <-r.closeConnCh:
				r.closeConn(id, conns, &connCount)
				closed = true
			default:
			}
		}
	}

	// Wait until all connections are closed before logging the finished message.
	// Besides, drain all close events to avoid blocking connections at writing to channels.
	for connCount > 0 {
		id := <-r.closeConnCh
		r.closeConn(id, conns, &connCount)
	}
	r.stop(err)
}

func (r *replay) constructMergeDecoders(ctx context.Context, readers []cmd.LineReader) (decoder, error) {
	var decoders []decoder

	for i, reader := range readers {
		decoder, err := r.constructDecoderForReader(ctx, reader, i)
		if err != nil {
			return nil, err
		}
		decoders = append(decoders, decoder)
	}
	if len(decoders) == 0 {
		return nil, errors.New("no decoder")
	}
	if len(decoders) == 1 {
		return decoders[0], nil
	}

	return newMergeDecoder(decoders...), nil
}

func (r *replay) constructDecoderForReader(ctx context.Context, reader cmd.LineReader, id int) (decoder, error) {
	idAllocator, err := cmd.NewConnIDAllocator(id)
	if err != nil {
		return nil, err
	}

	cmdDecoder := cmd.NewCmdDecoder(r.cfg.Format, r.dedup, r.lg)
	// It's better to filter out the commands in `readCommands` instead of `Decoder`. However,
	// the connection state is maintained in decoder. Filtering out commands here will make it'
	// impossible for decoder to know whether `use xxx` will be executed, and thus cannot maintain
	// the current session state correctly.
	cmdDecoder.SetCommandStartTime(r.cfg.CommandStartTime)
	if auditLogDecoder, ok := cmdDecoder.(cmd.AuditLogDecoder); ok {
		auditLogDecoder.SetPSCloseStrategy(r.cfg.PSCloseStrategy)
		auditLogDecoder.SetIDAllocator(idAllocator)
		auditLogDecoder.SetCommandEndTime(r.cfg.CommandEndTime)

		if r.cfg.FilterCommandWithRetry {
			auditLogDecoder.EnableFilterCommandWithRetry()
		}
		if len(r.cfg.UserAllowlist) > 0 {
			auditLogDecoder.SetUserAllowlist(r.cfg.UserAllowlist)
		}
	}

	var decoder decoder
	decoder = newSingleDecoder(cmdDecoder, reader, r.lg, r.fileExecTracker.onDecoded, r.fileExecTracker.markDecodeDone)
	if chanBufForEachDecoder > 0 {
		decoder = newBufferedDecoder(ctx, decoder, chanBufForEachDecoder, r.cfg.IgnoreErrs)
	}

	return decoder, nil
}

func (r *replay) constructStaticDecoder(ctx context.Context, readers []cmd.LineReader) (decoder, error) {
	decoder, err := r.constructMergeDecoders(ctx, readers)
	if err != nil {
		return nil, err
	}

	if r.cfg.BufSize > 0 {
		decoder = newBufferedDecoder(ctx, decoder, r.cfg.BufSize, r.cfg.IgnoreErrs)
	}
	return decoder, nil
}

func (r *replay) constructDynamicDecoder(ctx context.Context) (decoder, error) {
	decoder := newMergeDecoder()
	decoder.ctx = ctx
	// Initial discovery and the watcher invoke callbacks serially, so the
	// watcher owns this list after setup and releases it when discovery exits.
	var readers []cmd.LineReader
	closeReaders := func() {
		for _, reader := range readers {
			reader.Close()
		}
	}

	pathPrefix, err := dynamicInputPrefix(r.cfg.Input)
	if err != nil {
		return nil, err
	}
	watcher := store.NewDirWatcher(r.lg.Named("dir_watcher"), pathPrefix, func(filename string) error {
		h := fnv.New64a()
		// error is never returned for Hash
		_, _ = h.Write([]byte(filename))
		sum := h.Sum64()
		expectedReplayerIndex := sum % r.cfg.ReplayerCount
		if expectedReplayerIndex != r.cfg.ReplayerIndex {
			r.lg.Info("dir watcher skip new directory for other replayer", zap.String("dir", filename),
				zap.Uint64("expected_replayer_index", expectedReplayerIndex),
				zap.Uint64("replayer_index", r.cfg.ReplayerIndex))
			return nil
		}

		// determine the start time filter for the new reader
		filterTime := time.Time{}
		if !r.cfg.CommandEndTime.IsZero() {
			filterTime = r.cfg.CommandEndTime
		}
		curCmdEndTs := r.replayStats.CurCmdEndTs.Load()
		// Another native capture's progress does not mean commands in this
		// newly completed directory have been replayed.
		if curCmdEndTs > 0 && r.cfg.Format.IsAuditLogFormat() {
			t := time.Unix(0, curCmdEndTs)
			if t.After(filterTime) {
				filterTime = t
			}
		}

		r.lg.Info("dir watcher found new directory", zap.String("dir", filename), zap.Time("filter_time", filterTime))
		// The initial storage points at the parent. Open the watched directory itself.
		s, err := openWatchedDir(r.cfg.Input, filename)
		if err != nil {
			return err
		}

		// Append the new storage to the list for closing later.
		r.Lock()
		if err := ctx.Err(); err != nil {
			r.Unlock()
			s.Close()
			return err
		}

		reader, err := r.constructReaderForDir(s, filename, filterTime)
		if err != nil {
			r.Unlock()
			s.Close()
			if errors.Is(err, errTrafficMetaMissing) {
				decoder.SetInputPending(filename, true)
			}
			return err
		}
		newDecoder, err := r.constructDecoderForReader(ctx, reader, len(r.storages))
		if err != nil {
			r.Unlock()
			reader.Close()
			s.Close()
			return err
		}
		r.storages = append(r.storages, s)
		readers = append(readers, reader)
		r.Unlock()

		// Adding a reader may wait for Decode. Keep the replay lock free so
		// Stop can cancel decoding and let the watcher finish cleanup.
		decoder.AddDecoder(newDecoder)
		decoder.SetInputPending(filename, false)
		return nil
	}, r.storages[0])

	// Discover existing inputs first; decoding waits if none has published meta yet.
	err = watcher.WalkFiles(ctx)
	// If the first walk fails, return error directly.
	if err != nil {
		closeReaders()
		return nil, err
	}

	r.wg.RunWithRecover(func() {
		defer closeReaders()
		err := watcher.Watch(ctx)
		if err != nil {
			r.lg.Info("dir watcher exited", zap.Error(err))
			// readCommands owns final shutdown after draining connections.
			r.Lock()
			if r.err == nil {
				r.err = err
			}
			if r.cancel != nil {
				r.cancel()
			}
			r.Unlock()
		}
	}, nil, r.lg)

	if r.cfg.BufSize > 0 {
		return newBufferedDecoder(ctx, decoder, r.cfg.BufSize, r.cfg.IgnoreErrs), nil
	}
	return decoder, nil
}

func (r *replay) constructReaderForDir(inputStorage storeapi.Storage, dir string, filterTime time.Time) (cmd.LineReader, error) {
	cfg := store.ReaderCfg{
		Format:             r.cfg.Format,
		Dir:                dir,
		EncryptionKey:      r.cfg.encryptionKey,
		EncryptionMethod:   r.meta.EncryptMethod,
		FileNameFilterTime: filterTime,
		WaitOnEOF:          r.cfg.WaitOnEOF,
		FileList:           r.trafficFiles,
		AllowedDirs:        r.cfg.AllowedDirs,
	}
	if r.cfg.DynamicInput && !r.cfg.Format.IsAuditLogFormat() {
		// Each capture directory owns its meta. The watched parent has no
		// manifest, and authentication state must never be shared among children.
		_, authCfg, err := r.readTrafficMeta(inputStorage)
		if err != nil {
			if errors.Is(err, errTrafficMetaMissing) {
				// The capture publishes meta only after finalization. Leave this
				// directory unrecorded so the watcher retries it on its next scan.
				return nil, err
			}
			return nil, errors.Errorf("%w: %w", store.ErrReadTraffic, err)
		}
		cfg.EncryptionMethod = authCfg.EncryptionMethod
		cfg.EncryptionKey = authCfg.EncryptionKey
		cfg.FileList = authCfg.FileList
	}
	if cfg.FileNameFilterTime.IsZero() {
		cfg.FileNameFilterTime = r.cfg.CommandStartTime
	}
	reader, err := store.NewReader(r.lg.Named("loader"), inputStorage, cfg)
	if err != nil {
		return nil, err
	}

	return reader, nil
}

func (r *replay) constructReaders() ([]cmd.LineReader, error) {
	readers := r.cfg.readers
	inputs := strings.Split(r.cfg.Input, ",")
	if readers == nil {
		if len(inputs) != len(r.storages) {
			return nil, errors.Errorf("input count %d doesn't match storage count %d", len(inputs), len(r.storages))
		}

		for i, storage := range r.storages {
			reader, err := r.constructReaderForDir(storage, inputs[i], r.cfg.CommandEndTime)
			if err != nil {
				for _, r := range readers {
					r.Close()
				}
				return nil, err
			}

			readers = append(readers, reader)
		}
	}
	return readers, nil
}

func (r *replay) executeCmd(ctx context.Context, command *cmd.Command, conns map[uint64]conn.Conn, connCount *int) {
	conn, ok := conns[command.ConnID]
	if !ok {
		conn = r.connCreator(command.ConnID, command.UpstreamConnID)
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
		delete(conns, connID)
		*connCount--
	}
}

func (r *replay) Progress() (float64, time.Time, time.Time, time.Time, bool, error) {
	pendingCmds := r.replayStats.PendingCmds.Load()
	r.Lock()
	defer r.Unlock()
	if r.meta.Cmds > 0 {
		r.progress = float64(r.decodedCmds.Load()-uint64(pendingCmds)) / float64(r.meta.Cmds)
	}
	curCmdTs := time.Unix(0, r.replayStats.CurCmdTs.Load())
	curCmdEndTs := time.Unix(0, r.replayStats.CurCmdEndTs.Load())
	return r.progress, r.endTime, curCmdTs, curCmdEndTs, r.startTime.IsZero(), r.err
}

// loadTrafficMeta decides how traffic files are decrypted.
// The encryption method comes only from meta, and only after its HMAC verifies.
// Previous unauthenticated AES-256-CTR captures are not read: there is no decoder and no migration.
func (r *replay) loadTrafficMeta() error {
	r.meta = store.Meta{}
	r.trafficFiles = nil
	r.cfg.encryptionKey = nil
	if r.cfg.Format.IsAuditLogFormat() || r.cfg.DynamicInput {
		return nil
	}
	meta, cfg, err := r.readTrafficMeta(r.storages[0])
	if err != nil {
		return err
	}
	r.meta = meta
	r.trafficFiles = cfg.FileList
	r.cfg.encryptionKey = cfg.EncryptionKey
	return nil
}

// readTrafficMeta returns authentication settings for one directory without
// changing replay-wide state, so dynamic readers retain their own file lists.
func (r *replay) readTrafficMeta(storage storeapi.Storage) (store.Meta, store.ReaderCfg, error) {
	var meta store.Meta
	var cfg store.ReaderCfg
	m, exists, err := store.ReadMetaIfExists(storage, r.cfg.AllowedDirs)
	if err != nil {
		return meta, cfg, errors.Wrapf(err, "read traffic meta failed")
	}
	if !exists {
		// Static plaintext input may omit meta. Dynamic discovery needs meta
		// as a completion marker before opening any of the capture's files.
		if r.cfg.KeyFile != "" || r.cfg.DynamicInput {
			return meta, cfg, errTrafficMetaMissing
		}
		return meta, cfg, nil
	}
	meta = *m
	switch store.CanonicalEncryptMethod(meta.EncryptMethod) {
	case "", store.EncryptAesGCM:
	default:
		return meta, cfg, errors.Errorf("unsupported encrypt method in traffic meta: %s", meta.EncryptMethod)
	}
	keyFile, previousKeyFiles := r.encryptionKeyPaths()
	if keyFile != "" {
		key, err := store.FindEncryptionKey(meta, keyFile, previousKeyFiles)
		if err != nil {
			return meta, cfg, errors.Wrapf(err, "failed to load encryption key")
		}
		cfg.FileList, err = store.IndexTrafficFiles(meta.Files)
		if err != nil {
			return meta, cfg, err
		}
		if store.IsEncryptedMethod(meta.EncryptMethod) {
			cfg.EncryptionKey = key
		}
	} else if meta.MAC != "" || store.IsEncryptedMethod(meta.EncryptMethod) {
		// No key file: only an unsigned plaintext meta is valid.
		return meta, cfg, errors.Wrapf(errors.New("security.encryption-key-path is not set"), "failed to load encryption key")
	}
	meta.EncryptMethod = store.CanonicalEncryptMethod(meta.EncryptMethod)
	cfg.EncryptionMethod = meta.EncryptMethod
	return meta, cfg, nil
}

// encryptionKeyPaths returns the keys used to authenticate one capture.
// Dynamic replay reloads the current configuration so a retired previous key
// is not accepted for directories discovered after the reload.
func (r *replay) encryptionKeyPaths() (string, []string) {
	if r.cfg.DynamicInput && r.cfg.ConfigGetter != nil {
		if current := r.cfg.ConfigGetter.GetConfig(); current != nil {
			return current.Security.EncryptionKeyPath, current.Security.EncryptionPreviousKeyPaths
		}
	}
	return r.cfg.KeyFile, r.cfg.PreviousKeyFiles
}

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

	file, err := store.OpenLocalFile(r.cfg.CheckPointFilePath, os.O_WRONLY|os.O_CREATE, 0644, r.cfg.AllowedDirs)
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
	lg, closer, _ := r.openExecInfoLogger()
	if closer != nil {
		defer closer.Close()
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

func (r *replay) openExecInfoLogger() (*zap.Logger, io.Closer, error) {
	if len(r.cfg.OutputPath) == 0 {
		return nil, nil, nil
	}
	if r.cfg.AllowedDirs == nil {
		lg, _, _, err := logger.BuildLogger(&config.Log{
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
		return lg, nil, err
	}
	file, err := store.OpenLocalFile(r.cfg.OutputPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644, r.cfg.AllowedDirs)
	if err != nil {
		r.lg.Error("open replay output failed", zap.Error(err))
		return nil, nil, err
	}
	encfg := zap.NewProductionEncoderConfig()
	encfg.LevelKey = ""
	encfg.CallerKey = ""
	encfg.TimeKey = ""
	encfg.MessageKey = ""
	lg := zap.New(zapcore.NewCore(zapcore.NewJSONEncoder(encfg), zapcore.AddSync(file), zap.InfoLevel))
	return lg, file, nil
}

// stop is called when replaying commands fails or finishes, so no connection should be running.
func (r *replay) stop(err error) {
	r.Lock()
	defer r.Unlock()

	if r.cancel != nil {
		r.cancel()
		r.cancel = nil
	}
	r.decodeCancel = nil
	close(r.execInfoCh)
	if r.report != nil {
		r.report.Close()
		r.report = nil
	}
	r.endTime = time.Now()
	// decodedCmds - pendingCmds may be greater than replayedCmds because if a connection is closed unexpectedly,
	// the pending commands of that connection are discarded. We calculate the progress based on decodedCmds - pendingCmds.
	pendingCmds := r.replayStats.PendingCmds.Load()
	decodedCmds := r.decodedCmds.Load()
	if pendingCmds != 0 {
		r.lg.Warn("pending command count is not 0", zap.Int64("pending_cmds", pendingCmds))
	}
	commonFields := r.commonFields()
	fields := append(commonFields, []zap.Field{
		zap.Time("replay_start_time", r.startTime),
		zap.Time("replay_end_time", r.endTime),
		zap.Any("config", r.cfg),
	}...)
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
	if r.storages != nil && !reflect.ValueOf(r.storages).IsNil() {
		for _, s := range r.storages {
			s.Close()
		}
		r.storages = nil
	}
}

func (r *replay) commonFields() []zap.Field {
	decodeElapsed := r.replayStats.CurCmdTs.Load() - r.replayStats.FirstCmdTs.Load()
	r.dedup.Lock()
	dedup, _ := json.Marshal(r.dedup.Items)
	r.dedup.Unlock()
	return []zap.Field{
		zap.Uint64("replayed_cmds", r.replayStats.ReplayedCmds.Load()),
		zap.Uint64("filtered_cmds", r.replayStats.FilteredCmds.Load()),
		zap.Uint64("decoded_cmds", r.decodedCmds.Load()),
		zap.Uint64("exceptions", r.replayStats.ExceptionCmds.Load()),
		zap.Uint64("disconnects", r.replayStats.Disconnects.Load()),
		zap.Duration("total_wait_time", time.Duration(r.replayStats.TotalWaitTime.Load())), // if too short, decode is low
		zap.Duration("extra_wait_time", time.Duration(r.replayStats.ExtraWaitTime.Load())), // if non-zero, replay is slow
		zap.Duration("replay_elapsed", time.Since(r.startTime)),
		zap.Duration("decode_elapsed", time.Duration(decodeElapsed)), // if shorter than replay_elapsed, decode is slow
		zap.Time("last_cmd_start_ts", time.Unix(0, r.replayStats.CurCmdTs.Load())),
		zap.Time("last_cmd_end_ts", time.Unix(0, r.replayStats.CurCmdEndTs.Load())),
		zap.String("duplicated", hack.String(dedup)),
	}
}

func (r *replay) Wait() {
	r.wg.Wait()
}

func (r *replay) Stop(err error, graceful bool) {
	r.Lock()
	// already stopped
	if r.startTime.IsZero() {
		r.Unlock()
		return
	}
	r.err = err
	if graceful {
		r.decodeCancel()
	} else if r.cancel != nil {
		r.cancel()
		r.cancel = nil
	}
	r.Unlock()
	r.wg.Wait()
}

func (r *replay) Close() {
	r.Stop(errors.New("shutting down"), false)
}

// isLocalInput reports whether input is a filesystem path.
// An absolute path is always local, so a colon in a directory name is not a scheme.
// A URL that fails to parse is not local: http://host/a%zz must stay an invalid URL.
// file:/tmp and s3://bucket keep the URL parser.
func isLocalInput(input string) bool {
	if strings.HasPrefix(input, "/") {
		return true
	}
	u, err := url.Parse(input)
	if err != nil {
		return false
	}
	return u.Scheme == ""
}

// DirForInput returns the directory dynamic replay reads for one input.
// Object-store URLs keep their scheme and query; only the object path moves up one level.
// A local path stays lexical. url.Parse would decode %2e%2e and split on '?' or '#',
// opening a different directory from the path the caller checked.
func DirForInput(input string) (string, error) {
	if isLocalInput(input) {
		return filepath.Dir(input), nil
	}
	parsedURL, err := url.Parse(input)
	if err != nil {
		return "", err
	}
	parsedURL.Path = filepath.Dir(parsedURL.Path)
	return parsedURL.String(), nil
}

func dynamicInputPrefix(input string) (string, error) {
	if isLocalInput(input) {
		return strings.TrimLeft(input, "/"), nil
	}
	parsedURL, err := url.Parse(input)
	if err != nil {
		return "", err
	}
	return strings.TrimLeft(parsedURL.Path, "/"), nil
}

func openWatchedDir(input, filename string) (storeapi.Storage, error) {
	if isLocalInput(input) {
		return store.NewStorage(filename)
	}
	parsedURL, err := url.Parse(input)
	if err != nil {
		return nil, err
	}
	parsedURL.Path = filename
	return store.NewStorage(parsedURL.String())
}
