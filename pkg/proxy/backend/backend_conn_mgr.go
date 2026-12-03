// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package backend

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/errors"
	"github.com/pingcap/tiproxy/pkg/balance/router"
	"github.com/pingcap/tiproxy/pkg/metrics"
	pnet "github.com/pingcap/tiproxy/pkg/proxy/net"
	"github.com/pingcap/tiproxy/pkg/proxy/peeractive"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/capture"
	"github.com/pingcap/tiproxy/pkg/util/redact"
	"github.com/pingcap/tiproxy/pkg/util/waitgroup"
	"github.com/siddontang/go/hack"
	"go.uber.org/zap"
)

var (
	ErrCloseConnMgr    = errors.New("failed to close connection manager")
	ErrTargetUnhealthy = errors.New("target backend becomes unhealthy")
	ErrInTxn           = errors.New("connection is in transaction")
	ErrClosing         = errors.New("connection is closing")
)

const (
	// DialTimeout is the timeout for each dial.
	DialTimeout = 1 * time.Second
	// ConnectTimeout is the timeout for choosing and connecting to an available backend.
	ConnectTimeout = 15 * time.Second
	// TickerInterval is the interval for applying the backend keepalive policy.
	TickerInterval = 5 * time.Second
	// streamingForwardThreshold is the threshold for streaming forward.
	streamingForwardThreshold = pnet.MaxPayloadLen
)

const (
	sqlQueryState    = "SHOW SESSION_STATES"
	sqlSetState      = "SET SESSION_STATES '%s'"
	sessionStatesCol = "Session_states"
	sessionTokenCol  = "Session_token"
	currentDBKey     = "current-db"
)

type signalType int

const (
	signalTypeRedirect signalType = iota
	signalTypeGracefulClose
	signalTypeNums
)

type redirectResult struct {
	err  error
	from string
	to   string
}

const (
	statusActive      int32 = iota
	statusNotifyClose       // notified to graceful close
	statusClosing           // really closing
	statusClosed
)

// Default values for ExponentialBackOff
// See https://pkg.go.dev/github.com/cenkalti/backoff/v4
const (
	defaultExponentialBackOffInitialInterval     = 100 * time.Millisecond
	defaultExponentialBackOffRandomizationFactor = 0.5
	defaultExponentialBackOffMultiplier          = 2
	defaultExponentionBackOffMaxInterval         = 4 * time.Second
)

type BCConfig struct {
<<<<<<< HEAD
	HealthyKeepAlive   config.KeepAlive
	UnhealthyKeepAlive config.KeepAlive
	// ShuttingDown reports whether TiProxy is in graceful shutdown. It may be nil, e.g. for replaying traffic.
	ShuttingDown                  func() bool
	CheckBackendInterval          time.Duration
	UnhealthyCheckBackendInterval time.Duration
	ConnectTimeout                time.Duration
	ConnBufferSize                int
	ProxyProtocol                 bool
	RequireBackendTLS             bool
}

func (cfg *BCConfig) check() {
	if cfg.CheckBackendInterval == time.Duration(0) {
		cfg.CheckBackendInterval = CheckBackendInterval
	}
	if cfg.UnhealthyCheckBackendInterval == time.Duration(0) {
		cfg.UnhealthyCheckBackendInterval = UnhealthyCheckBackendInterval
=======
	HealthyKeepAlive    config.KeepAlive
	UnhealthyKeepAlive  config.KeepAlive
	FromPublicEndpoints func(addr net.Addr) bool
	DialContext         func(ctx context.Context, backend router.BackendInst, addr string) (net.Conn, error)
	// PeerPoller watches established client and backend sockets. Nil disables watching.
	PeerPoller *peeractive.Poller
	// ShuttingDown reports whether TiProxy is in graceful shutdown. It may be nil, e.g. for replaying traffic.
	ShuttingDown      func() bool
	DialTimeout       time.Duration
	ConnectTimeout    time.Duration
	ConnBufferSize    int
	ProxyProtocol     bool
	RequireBackendTLS bool
}

func (cfg *BCConfig) check() {
	if cfg.DialTimeout == time.Duration(0) {
		cfg.DialTimeout = DialTimeout
>>>>>>> 6ca0c4b7 (proxy: close connections when the peer TCP connection shuts down (#1457))
	}
	if cfg.ConnectTimeout == time.Duration(0) {
		cfg.ConnectTimeout = ConnectTimeout
	}
}

// backendSnap is the current backend connection and the backend it belongs to.
// Writers replace the whole value while holding processLock. The shared backend monitor may load it without the lock.
type backendSnap struct {
	io      pnet.PacketIO
	backend router.BackendInst
}

// BackendConnManager migrates a session from one BackendConnection to another.
//
// The signal processing goroutine tries to migrate the session once it receives a signal.
// If the session is not ready at that time, the cmd executing goroutine will try after executing commands.
//
// If redirection fails, it doesn't retry and waits for the next signal, because:
// - If it disconnects immediately: it's even worse than graceful shutdown.
// - If it retries after each command: the latency will be unacceptable afterwards if it always fails.
// - If it stops receiving signals: the previous new backend may be abnormal but the next new backend may be good.
type BackendConnManager struct {
	// processLock makes all processes exclusive.
	processLock sync.Mutex
	wg          waitgroup.WaitGroup
	// signalReceived is used to notify the signal processing goroutine.
	signalReceived chan signalType
	authenticator  *Authenticator
	cmdProcessor   *CmdProcessor
	eventReceiver  atomic.Pointer[router.ConnEventReceiver]
	config         *BCConfig
	// lg is published atomically. Disconnect callbacks and the backend monitor read it
	// without processLock; UpdateLogger only replaces the pointer. zap loggers are immutable.
	lg atomic.Pointer[zap.Logger]
	// Redirect() sets it without lock. It will be set to nil after migration.
	redirectInfo atomic.Pointer[router.BackendInst]
	// redirectResCh is used to notify the event receiver asynchronously.
	redirectResCh chan *redirectResult
	// GracefulClose() sets it without lock.
	closeStatus atomic.Int32
	// readingCmd protects packet reads after Peek succeeds and before processLock
	// is held. It does not synchronize Peek itself with graceful close.
	readingCmd atomic.Bool
	// peer orders publication of a backend with the shutdown decision.
	// The watcher locks it. Do not hold it across dials or command I/O, and do not
	// take processLock while holding it.
	// inCommand stays true after COM_QUIT until teardown. pendingClose records a
	// backend shutdown and is cleared when a new backend is published.
	peer struct {
		sync.Mutex
		inCommand    bool
		pendingClose *peeractive.PeerClose
	}
	// The time when the connection was created.
	createTime time.Time
	// The last time when the backend is active.
	lastActiveTime time.Time
	// The traffic recorded last time.
	inBytes, inPackets, outBytes, outPackets uint64
	// cancelFunc is used to cancel the signal processing goroutine.
	cancelFunc context.CancelFunc
	// Connect publishes an immutable interface value before checking closeStatus,
	// so ForceClose can load it without processLock even during the handshake.
	clientIO atomic.Pointer[pnet.PacketIO]
	// backendSnap is the current backend connection paired with its backend.
	backendSnap      atomic.Pointer[backendSnap]
	backendTLS       *tls.Config
	handshakeHandler HandshakeHandler
	ctxmap           struct {
		sync.Mutex
		m map[any]any
	}
	connectionID uint64
	quitSource   atomic.Int32 // ForceClose writes this without processLock.
	cpt          capture.Capture
}

// NewBackendConnManager creates a BackendConnManager.
func NewBackendConnManager(logger *zap.Logger, handshakeHandler HandshakeHandler, cpt capture.Capture, connectionID uint64, config *BCConfig) *BackendConnManager {
	config.check()
	mgr := &BackendConnManager{
		config:           config,
		connectionID:     connectionID,
		cmdProcessor:     NewCmdProcessor(logger.Named("cp")),
		handshakeHandler: handshakeHandler,
		authenticator:    NewAuthenticator(config),
		// There are 2 types of signals, which may be sent concurrently.
		signalReceived: make(chan signalType, signalTypeNums),
		redirectResCh:  make(chan *redirectResult, 1),
		cpt:            cpt,
	}
	mgr.lg.Store(logger)
	mgr.ctxmap.m = make(map[any]any)
	mgr.SetValue(ConnContextKeyConnID, connectionID)
	return mgr
}

// ConnectionID implements RedirectableConn.ConnectionID interface.
// It returns the ID of the frontend connection. The ID stays still after session migration.
func (mgr *BackendConnManager) ConnectionID() uint64 {
	return mgr.connectionID
}

// Connect connects to the first backend and then start watching redirection signals.
func (mgr *BackendConnManager) Connect(ctx context.Context, clientIO pnet.PacketIO, frontendTLSConfig, backendTLSConfig *tls.Config, username, password string) error {
	mgr.processLock.Lock()
	defer mgr.processLock.Unlock()

	mgr.backendTLS = backendTLSConfig
	mgr.clientIO.Store(&clientIO)

	if mgr.closeStatus.Load() >= statusNotifyClose {
		mgr.quitSource.CompareAndSwap(int32(SrcNone), int32(SrcProxyQuit))
		return errors.New("graceful shutdown before connecting")
	}
	startTime := time.Now()
	mgr.createTime = startTime
	var err error
	if len(username) == 0 {
		// real client
		err = mgr.authenticator.handshakeFirstTime(ctx, mgr.logger().Named("authenticator"), mgr, clientIO, mgr.handshakeHandler, mgr.getBackendIO, frontendTLSConfig, backendTLSConfig)
	} else {
		// fake client, used for replaying traffic
<<<<<<< HEAD
		err = mgr.authenticator.handshakeWithBackend(ctx, mgr.logger.Named("authenticator"), mgr, mgr.handshakeHandler, username, password, mgr.getBackendIO, backendTLSConfig)
	}
=======
		err = mgr.authenticator.handshakeWithBackend(ctx, mgr.logger().Named("authenticator"), mgr, mgr.handshakeHandler, username, password, dbName, mgr.getBackendIO, backendTLSConfig)
	}
	mgr.lg.Store(mgr.logger().With(zap.Stringer("client_addr", clientIO.RemoteAddr()), zap.Stringer("proxy_addr", clientIO.ProxyAddr())))
>>>>>>> 6ca0c4b7 (proxy: close connections when the peer TCP connection shuts down (#1457))
	if err != nil {
		src := Error2Source(err)
		mgr.handshakeHandler.OnHandshake(mgr, mgr.ServerAddr(), err, src)
		// For some errors, convert them to MySQL errors and send them to the client.
		if clientErr := ErrToClient(err); clientErr != nil {
			if writeErr := clientIO.WritePacket(pnet.MakeUserError(clientErr), true); writeErr != nil {
				mgr.logger().Warn("writing error to client failed", zap.NamedError("mysql_err", clientErr), zap.NamedError("write_err", writeErr))
			}
		}
		mgr.quitSource.CompareAndSwap(int32(SrcNone), int32(src))
		return err
	}
	mgr.handshakeHandler.OnHandshake(mgr, mgr.ServerAddr(), nil, SrcNone)
	endTime := time.Now()
	addHandshakeMetrics(mgr.ServerAddr(), endTime.Sub(startTime))
	snap := mgr.backendSnap.Load()
	mgr.updateTraffic(snap.io, snap.backend)

	mgr.cmdProcessor.capability = mgr.authenticator.capability
	childCtx, cancelFunc := context.WithCancel(ctx)
	mgr.cancelFunc = func() {
		cancelFunc()
	}
	mgr.lastActiveTime = endTime
	if mgr.cpt != nil && !reflect.ValueOf(mgr.cpt).IsNil() {
		mgr.cpt.InitConn(endTime, mgr.connectionID, mgr.authenticator.dbname)
	}
	// Handshake reads already observe a backend FIN. Watch only the established sockets,
	// so that FIN cannot drop an error packet still buffered for the client.
	mgr.watchBackend(snap.io)
	if clientIO != nil {
		clientIO.WatchPeerDisconnect(mgr.config.PeerPoller, mgr.onClientDisconnect)
	}
	mgr.wg.RunWithRecover(func() {
		mgr.processSignals(childCtx)
	}, func(_ any) {
		// If we do not clean up, the router may retain the connection forever and the TiDB won't be released in the
		// Serverless Tier.
		_ = mgr.Close()
	}, mgr.logger())
	return nil
}

func (mgr *BackendConnManager) newExponentialBackOff() *backoff.ExponentialBackOff {
	b := &backoff.ExponentialBackOff{
		InitialInterval:     defaultExponentialBackOffInitialInterval,
		RandomizationFactor: defaultExponentialBackOffRandomizationFactor,
		Multiplier:          defaultExponentialBackOffMultiplier,
		MaxInterval:         defaultExponentionBackOffMaxInterval,
		MaxElapsedTime:      mgr.config.ConnectTimeout,
		Stop:                backoff.Stop,
		Clock:               backoff.SystemClock,
	}
	b.Reset()
	return b
}

// abandonRoutedBackend removes the registration left by a previous successful dial during handshake.
// It is called at the beginning of getBackendIO before routing to another backend.
func (mgr *BackendConnManager) abandonRoutedBackend() {
	receiver := mgr.getEventReceiver()
	snap := mgr.backendSnap.Load()
	if receiver == nil || snap == nil || snap.backend == nil {
		return
	}
<<<<<<< HEAD
	if err := receiver.OnConnClosed(snap.backend.Addr(), mgr); err != nil {
		mgr.logger.Warn("abandon routed backend failed", zap.String("backend_addr", snap.backend.Addr()), zap.NamedError("notify_err", err))
=======
	if err := receiver.OnConnClosed(snap.backend.ID(), mgr); err != nil {
		mgr.logger().Warn("abandon routed backend failed", zap.String("backend_id", snap.backend.ID()),
			zap.String("backend_addr", snap.backend.Addr()), zap.NamedError("notify_err", err))
>>>>>>> 6ca0c4b7 (proxy: close connections when the peer TCP connection shuts down (#1457))
	}
	// Clear the receiver so that Close() won't clean up again.
	mgr.eventReceiver.Store(nil)
	mgr.redirectInfo.Store(nil)
}

func (mgr *BackendConnManager) getBackendIO(ctx context.Context, cctx ConnContext, resp *pnet.HandshakeResp) (pnet.PacketIO, error) {
	mgr.abandonRoutedBackend()
	r, err := mgr.handshakeHandler.GetRouter(cctx, resp)
	if err != nil {
		return nil, errors.Wrap(err, ErrProxyErr)
	}
	// Reasons to wait:
	// - The TiDB instances may not be initialized yet
	// - One TiDB may be just shut down and another is just started but not ready yet
	bctx, cancel := context.WithTimeout(ctx, mgr.config.ConnectTimeout)
<<<<<<< HEAD
	selector := r.GetBackendSelector()
=======
	ci := router.ClientInfo{}
	if clientIO := mgr.loadClientIO(); clientIO != nil {
		ci.ClientAddr = clientIO.RemoteAddr()
		ci.ProxyAddr = clientIO.ProxyAddr()
	}
	if addr, ok := cctx.Value(ConnContextKeyConnAddr).(string); ok {
		_, port, splitErr := net.SplitHostPort(addr)
		if splitErr != nil {
			mgr.logger().Error("checking port failed", zap.String("listener_addr", addr), zap.Error(splitErr))
		} else {
			ci.ListenerPort = port
		}
	}
	selector := r.GetBackendSelector(ci)
>>>>>>> 6ca0c4b7 (proxy: close connections when the peer TCP connection shuts down (#1457))
	startTime := time.Now()
	var addr string
	var backend router.BackendInst
	var origErr error
	io, err := backoff.RetryNotifyWithData(
		func() (pnet.PacketIO, error) {
			if mgr.closeStatus.Load() >= statusClosing {
				return nil, backoff.Permanent(ErrClosing)
			}
			addr = ""
			// Try to connect to all backup backends one by one.
			if backend, err = selector.Next(); err == router.ErrNoBackend {
				return nil, ErrProxyNoBackend
			} else if err != nil {
				return nil, backoff.Permanent(errors.Wrap(err, ErrProxyErr))
			}

			var cn net.Conn
			addr = backend.Addr()
			cn, err = net.DialTimeout("tcp", addr, DialTimeout)
			selector.Finish(mgr, err == nil)
			if err != nil {
				metrics.DialBackendFailCounter.WithLabelValues(addr).Inc()
				return nil, errors.Wrap(errors.Wrapf(err, "dial backend %s error", addr), ErrBackendHandshake)
			}

			// NOTE: should use DNS name as much as possible
			// Usually certs are signed with domain instead of IP addrs
			// And `RemoteAddr()` will return IP addr
			backendIO := pnet.PacketIO(pnet.NewPacketIO(cn, mgr.logger(), mgr.config.ConnBufferSize, pnet.WithRemoteAddr(addr, cn.RemoteAddr()), pnet.WithWrapError(ErrBackendConn)))
			// Publish before authentication so shutdown can interrupt the handshake.
			mgr.publishBackend(backendIO, backend)
			// ForceClose during dial wakes the new socket inside publishBackend.
			// Fail the attempt so the handshake does not continue on it.
			if mgr.closeStatus.Load() >= statusClosing {
				return nil, backoff.Permanent(ErrClosing)
			}
			mgr.applyHealthPolicy()
			return backendIO, nil
		},
		backoff.WithContext(mgr.newExponentialBackOff(), bctx),
		func(err error, d time.Duration) {
			origErr = err
			mgr.handshakeHandler.OnHandshake(cctx, addr, err, Error2Source(err))
		},
	)
	cancel()

	duration := time.Since(startTime)
	addGetBackendMetrics(duration, err == nil)
	if err != nil {
<<<<<<< HEAD
		mgr.logger.Error("get backend failed", zap.Duration("duration", duration), zap.NamedError("last_err", origErr))
	} else if duration >= time.Second {
		mgr.logger.Warn("get backend slow", zap.Duration("duration", duration), zap.NamedError("last_err", origErr),
=======
		mgr.logger().Error("get backend failed", zap.Duration("duration", duration), zap.Int("retry_count", retryCount), zap.NamedError("last_err", origErr))
	} else if duration >= time.Second {
		mgr.logger().Warn("get backend slow", zap.Duration("duration", duration), zap.Int("retry_count", retryCount), zap.NamedError("last_err", origErr),
>>>>>>> 6ca0c4b7 (proxy: close connections when the peer TCP connection shuts down (#1457))
			zap.String("backend_addr", mgr.ServerAddr()))
	}
	if err != nil && errors.Is(err, context.DeadlineExceeded) {
		if origErr != nil {
			err = origErr
		}
	}
	return io, err
}

// ExecuteCmd forwards messages between the client and the backend.
// If it finds that the session is ready for redirection, it migrates the session.
func (mgr *BackendConnManager) ExecuteCmd(ctx context.Context) (cmd pnet.Command, err error) {
	clientIO := mgr.loadClientIO()
	if clientIO == nil {
		err = ErrClosing
		return
	}
	startTime := time.Now()
	var firstByte byte
	var firstPktLen int
	firstByte, firstPktLen, err = clientIO.PeekPacketFirstByte()
	if err != nil {
		mgr.setQuitSourceByErr(err)
		return
	}
	mgr.readingCmd.Store(true)
	defer mgr.readingCmd.Store(false)
	cmd = pnet.Command(firstByte)
	var request []byte
	// If the packet is too large, forward it in the streaming mode to avoid OOM.
	// In this case, the request won't be captured.
	streamingForward := true
	if firstPktLen < streamingForwardThreshold || cmd == pnet.ComChangeUser {
		request, err = clientIO.ReadPacket()
		if err != nil {
			mgr.setQuitSourceByErr(err)
			return
		}
		streamingForward = false
		if mgr.cpt != nil && !reflect.ValueOf(mgr.cpt).IsNil() {
			mgr.cpt.Capture(request, startTime, mgr.connectionID, mgr.initForCapture)
		}
	} else {
		mgr.logger().Info("streaming forward too large packet", zap.Int("first_pkt_len", firstPktLen), zap.Stringer("cmd", cmd))
	}
	mgr.processLock.Lock()
	// The command is now covered by processLock. Clear the flag so a graceful close
	// requested while the packet was being read can run after this command finishes.
	mgr.readingCmd.Store(false)
	defer func() {
		if err != nil && !pnet.IsMySQLError(err) {
			mgr.setQuitSourceByErr(err)
		}
		mgr.handshakeHandler.OnTraffic(mgr)
		now := time.Now()
		if err != nil && errors.Is(err, ErrBackendConn) {
			var query string
			if cmd == pnet.ComQuery && !streamingForward {
				query = parser.Normalize(pnet.ParseQueryPacket(request[1:]), "ON")
				if len(query) > 256 {
					query = query[:256]
				}
			}
			// idle_time: maybe the idle time exceeds wait_timeout?
			// execute_time and query: maybe this query causes TiDB OOM?
			mgr.logger().Info("backend disconnects", zap.Duration("idle_time", now.Sub(mgr.lastActiveTime)),
				zap.Duration("execute_time", now.Sub(startTime)), zap.Stringer("cmd", cmd), zap.String("query", query))
		}
		mgr.lastActiveTime = now
		mgr.processLock.Unlock()
		metrics.QueryTimeSinceConnCreationHistogram.Observe(startTime.Sub(mgr.createTime).Seconds())
	}()
	if firstPktLen < 1 {
		err = mysql.ErrMalformPacket
		return
	}

	// Once the request is accepted, it's treated in the transaction, so we don't check graceful shutdown here.
	if mgr.closeStatus.Load() >= statusClosing {
		return
	}
	// TiDB reports an error for COM_PING during graceful shutdown so that the clients and the load
	// balancers know this instance is draining. TiProxy behaves the same for its own shutdown.
	if cmd == pnet.ComPing && mgr.config.ShuttingDown != nil && mgr.config.ShuttingDown() {
		err = mgr.writeShutdownErr()
		return
	}
	// Let the command drain the backend response before applying a backend shutdown.
	mgr.peer.Lock()
	mgr.peer.inCommand = true
	mgr.peer.Unlock()
	defer mgr.finishCommand(cmd, &err)
	waitingRedirect := mgr.redirectInfo.Load() != nil
	var holdRequest bool
	snap := mgr.backendSnap.Load()
	backendIO := snap.io
<<<<<<< HEAD
=======
	if cmd == pnet.ComStmtPrepare {
		mgr.cmdProcessor.prepareEndHook = func(id uint32) {
			stmtID = id
		}
	}
	// The backend closes after COM_QUIT. Drop the watch before the write so that
	// close is not reported as a backend failure.
	if cmd == pnet.ComQuit {
		if backendIO != nil {
			backendIO.UnwatchPeerDisconnect()
		}
	}
>>>>>>> 6ca0c4b7 (proxy: close connections when the peer TCP connection shuts down (#1457))
	holdRequest, err = mgr.cmdProcessor.executeCmd(request, clientIO, backendIO, waitingRedirect, streamingForward)
	if !holdRequest {
		addCmdMetrics(cmd, backendIO.RemoteAddr().String(), startTime)
		mgr.updateTraffic(backendIO, snap.backend)
	}
	if err != nil {
		if !pnet.IsMySQLError(err) {
			return
		} else {
			// Always redact the error message. The values don't matter anyway.
			mgr.logger().Debug("got a mysql error", zap.String("error", redact.ErrorMessage(err.Error(), config.RedactInfoLogOn)), zap.Stringer("cmd", cmd))
		}
	}
	if err == nil {
		switch cmd {
		case pnet.ComQuit:
			return
		case pnet.ComSetOption:
			val := binary.LittleEndian.Uint16(request[1:])
			switch val {
			case 0:
				mgr.authenticator.capability |= pnet.ClientMultiStatements
				mgr.cmdProcessor.capability |= pnet.ClientMultiStatements
			case 1:
				mgr.authenticator.capability &^= pnet.ClientMultiStatements
				mgr.cmdProcessor.capability &^= pnet.ClientMultiStatements
			default:
				err = errors.Wrapf(mysql.ErrMalformPacket, "unrecognized set_option value:%d", val)
				return
			}
		case pnet.ComChangeUser:
			// Critical errors should not happen because CmdProcessor has parsed it already.
			req, _ := pnet.ParseChangeUser(request, mgr.authenticator.capability)
			mgr.authenticator.changeUser(req)
		}
	}
	// Even if it meets an MySQL error, it may have changed the status, such as when executing multi-statements.
	if mgr.cmdProcessor.finishedTxn() {
		if mgr.closeStatus.Load() == statusNotifyClose {
			mgr.tryGracefulClose(ctx)
		} else if waitingRedirect {
			mgr.tryRedirect(ctx)
		}
	}
	// Execute the held request no matter redirection succeeds or not.
	if holdRequest {
		if mgr.closeStatus.Load() >= statusNotifyClose {
			err = ErrClosing
			return
		}
		snap = mgr.backendSnap.Load()
		backendIO = snap.io
		_, err = mgr.cmdProcessor.executeCmd(request, clientIO, backendIO, false, streamingForward)
		addCmdMetrics(cmd, backendIO.RemoteAddr().String(), startTime)
		mgr.updateTraffic(backendIO, snap.backend)
	}
	return
}

// writeShutdownErr replies to the client with the same error as TiDB does when it's shutting down.
// The connection is kept alive, so it returns a MySQL error rather than a connection error.
func (mgr *BackendConnManager) writeShutdownErr() error {
	clientIO := mgr.loadClientIO()
	if clientIO == nil {
		return ErrClosing
	}
	myErr := mysql.NewDefaultError(mysql.ER_SERVER_SHUTDOWN)
	if err := clientIO.WritePacket(pnet.MakeErrPacket(myErr), true); err != nil {
		return err
	}
	return myErr
}

func (mgr *BackendConnManager) updateTraffic(backendIO pnet.PacketIO, backend router.BackendInst) {
	inBytes, inPackets, outBytes, outPackets := backendIO.InBytes(), backendIO.InPackets(), backendIO.OutBytes(), backendIO.OutPackets()
	addTraffic(backendIO.RemoteAddr().String(), inBytes-mgr.inBytes, inPackets-mgr.inPackets, outBytes-mgr.outBytes, outPackets-mgr.outPackets, backend.Local())
	mgr.inBytes, mgr.inPackets, mgr.outBytes, mgr.outPackets = inBytes, inPackets, outBytes, outPackets
}

// SetEventReceiver implements RedirectableConn.SetEventReceiver interface.
// The receiver sends redirection signals and watches redirecting events.
func (mgr *BackendConnManager) SetEventReceiver(receiver router.ConnEventReceiver) {
	mgr.eventReceiver.Store(&receiver)
}

func (mgr *BackendConnManager) getEventReceiver() router.ConnEventReceiver {
	eventReceiver := mgr.eventReceiver.Load()
	if eventReceiver == nil {
		return nil
	}
	return *eventReceiver
}

func (mgr *BackendConnManager) initSessionStates(backendIO pnet.PacketIO, sessionStates string) error {
	// Do not lock here because the caller already locks.
	sessionStates = strings.ReplaceAll(sessionStates, "\\", "\\\\")
	sessionStates = strings.ReplaceAll(sessionStates, "'", "\\'")
	sql := fmt.Sprintf(sqlSetState, sessionStates)
	_, _, err := mgr.cmdProcessor.query(backendIO, sql)
	return err
}

func (mgr *BackendConnManager) querySessionStates(backendIO pnet.PacketIO) (sessionStates, sessionToken string, err error) {
	// Do not lock here because the caller already locks.
	var result *mysql.Resultset
	if result, _, err = mgr.cmdProcessor.query(backendIO, sqlQueryState); err != nil {
		return
	}
	if sessionStates, err = result.GetStringByName(0, sessionStatesCol); err != nil {
		return
	}
	sessionToken, err = result.GetStringByName(0, sessionTokenCol)
	return
}

func (mgr *BackendConnManager) initForCapture() (string, error) {
	mgr.processLock.Lock()
	defer mgr.processLock.Unlock()
	if mgr.closeStatus.Load() >= statusClosing {
		return "", ErrClosing
	}
	if !mgr.cmdProcessor.finishedTxn() {
		return "", ErrInTxn
	}
	sessionStates, _, err := mgr.querySessionStates(mgr.loadBackendIO())
	if err != nil {
		return "", err
	}
	sessionStates = strings.ReplaceAll(sessionStates, "\\", "\\\\")
	sessionStates = strings.ReplaceAll(sessionStates, "'", "\\'")
	return fmt.Sprintf(sqlSetState, sessionStates), nil
}

// processSignals runs in a goroutine to:
// - Receive redirection signals and then try to migrate the session.
// - Send redirection results to the event receiver.
func (mgr *BackendConnManager) processSignals(ctx context.Context) {
	for {
		select {
		case s := <-mgr.signalReceived:
			func() {
				mgr.processLock.Lock()
				defer mgr.processLock.Unlock()
				switch s {
				case signalTypeGracefulClose:
					mgr.tryGracefulClose(ctx)
				case signalTypeRedirect:
					mgr.tryRedirect(ctx)
				}
			}()
		case rs := <-mgr.redirectResCh:
			mgr.notifyRedirectResult(ctx, rs)
		case <-ctx.Done():
			return
		}
	}
}

// tryRedirect tries to migrate the session if the session is redirect-able.
// NOTE: processLock should be held before calling this function.
func (mgr *BackendConnManager) tryRedirect(ctx context.Context) {
	backendInst := mgr.redirectInfo.Load()
	// No redirection signal or redirection is finished.
	if backendInst == nil {
		return
	}
	// Redirection will be retried after the next command finishes.
	if !mgr.cmdProcessor.finishedTxn() {
		return
	}

	snap := mgr.backendSnap.Load()
	rs := &redirectResult{
		from: mgr.ServerAddr(),
		to:   (*backendInst).Addr(),
	}
	defer func() {
		// The `mgr` won't be notified again before it calls `OnRedirectSucceed`, so simply `StorePointer` is also fine.
		mgr.redirectInfo.Store(nil)
		// Notifying may block. Notify the receiver asynchronously to:
		// - Reduce the latency of session migration
		// - Avoid the risk of deadlock
		mgr.redirectResCh <- rs
	}()
	// Even if the connection is closing, the redirection result must still be sent to recover the connection scores.
	if mgr.closeStatus.Load() >= statusNotifyClose || ctx.Err() != nil {
		rs.err = ErrClosing
		return
	}
	// It may have been too long since the redirection signal was sent, and the target backend may be unhealthy now.
	if !(*backendInst).Healthy() {
		rs.err = ErrTargetUnhealthy
		return
	}
	backendIO := snap.io
	clientIO := mgr.loadClientIO()
	if clientIO == nil {
		rs.err = ErrClosing
		return
	}
	var sessionStates, sessionToken string
	if sessionStates, sessionToken, rs.err = mgr.querySessionStates(backendIO); rs.err != nil {
		// If the backend connection is closed, also close the client connection.
		// Otherwise, if the client is idle, the mgr will keep retrying.
		if errors.Is(rs.err, net.ErrClosed) || pnet.IsDisconnectError(rs.err) || errors.Is(rs.err, os.ErrDeadlineExceeded) {
			// ForceClose stores SrcProxyQuit before it wakes this read. Do not replace that source.
			mgr.quitSource.CompareAndSwap(int32(SrcNone), int32(SrcBackendNetwork))
			if ignoredErr := clientIO.GracefulClose(); ignoredErr != nil {
				mgr.logger().Warn("graceful close client IO error", zap.Error(ignoredErr))
			}
		}
		return
	}
	if ctx.Err() != nil {
		rs.err = ctx.Err()
		return
	}
	if rs.err = mgr.updateAuthInfoFromSessionStates(hack.Slice(sessionStates)); rs.err != nil {
		return
	}

	var cn net.Conn
	cn, rs.err = net.DialTimeout("tcp", rs.to, DialTimeout)
	if rs.err != nil {
		mgr.handshakeHandler.OnHandshake(mgr, rs.to, rs.err, SrcBackendNetwork)
		return
	}
<<<<<<< HEAD
	newBackendIO := pnet.PacketIO(pnet.NewPacketIO(cn, mgr.logger, mgr.config.ConnBufferSize, pnet.WithRemoteAddr(rs.to, cn.RemoteAddr()), pnet.WithWrapError(ErrBackendConn)))
=======
	newBackendIO := pnet.PacketIO(pnet.NewPacketIO(cn, mgr.logger(), mgr.config.ConnBufferSize, pnet.WithRemoteAddr((*backendInst).Addr(), cn.RemoteAddr()), pnet.WithWrapError(ErrBackendConn)))
>>>>>>> 6ca0c4b7 (proxy: close connections when the peer TCP connection shuts down (#1457))

	if rs.err = mgr.authenticator.handshakeSecondTime(mgr.logger(), clientIO, newBackendIO, mgr.backendTLS, sessionToken); rs.err == nil {
		rs.err = mgr.initSessionStates(newBackendIO, sessionStates)
	} else {
		mgr.handshakeHandler.OnHandshake(mgr, newBackendIO.RemoteAddr().String(), rs.err, Error2Source(rs.err))
	}
	if rs.err != nil {
		if ignoredErr := newBackendIO.Close(); ignoredErr != nil && !pnet.IsDisconnectError(ignoredErr) {
			mgr.logger().Error("close new backend connection failed", zap.Error(ignoredErr))
		}
		return
	}
	mgr.updateTraffic(backendIO, snap.backend)
	mgr.inBytes, mgr.inPackets, mgr.outBytes, mgr.outPackets = 0, 0, 0, 0
	mgr.updateTraffic(newBackendIO, *backendInst)
	// Publish and watch the new socket before closing the old one. The old close
	// is local, and the callback ignores a socket that is no longer published.
	mgr.publishBackend(newBackendIO, *backendInst)
	mgr.watchBackend(newBackendIO)
	if ignoredErr := backendIO.Close(); ignoredErr != nil && !pnet.IsDisconnectError(ignoredErr) {
		mgr.logger().Error("close previous backend connection failed", zap.Error(ignoredErr))
	}
	mgr.applyHealthPolicy()
	mgr.handshakeHandler.OnHandshake(mgr, mgr.ServerAddr(), nil, SrcNone)
}

// The original db in the auth info may be dropped during the session, so we need to authenticate with the current db.
// The user may be renamed during the session, but the session cannot detect it, so this will affect the user.
// TODO: this may be a security problem: a different new user may just be renamed to this user name.
func (mgr *BackendConnManager) updateAuthInfoFromSessionStates(sessionStates []byte) error {
	var statesMap map[string]any
	if err := json.Unmarshal(sessionStates, &statesMap); err != nil {
		return errors.Wrapf(err, "unmarshal session states error")
	}
	// The currentDBKey may be omitted if it's empty. In this case, we still need to update it.
	if currentDB, ok := statesMap[currentDBKey].(string); ok {
		mgr.authenticator.updateCurrentDB(currentDB)
	}
	return nil
}

// Redirect implements RedirectableConn.Redirect interface. It redirects the current session to the newAddr.
// Note that the caller requires the function to be non-blocking.
func (mgr *BackendConnManager) Redirect(backendInst router.BackendInst) bool {
	// NOTE: BackendConnManager may be closing concurrently because of no lock.
	if mgr.closeStatus.Load() >= statusNotifyClose {
		return false
	}
	mgr.redirectInfo.Store(&backendInst)
	// Generally, it won't wait because the caller won't send another signal before the previous one finishes.
	mgr.signalReceived <- signalTypeRedirect
	return true
}

// markClosing reports whether this call moved the session into statusClosing.
func (mgr *BackendConnManager) markClosing() bool {
	for {
		status := mgr.closeStatus.Load()
		if status >= statusClosing {
			return false
		}
		if mgr.closeStatus.CompareAndSwap(status, statusClosing) {
			return true
		}
	}
}

// ForceClose interrupts both peers without waiting for SQL execution or a transaction.
// It is used for memory pressure and backend failover timeouts.
func (mgr *BackendConnManager) ForceClose() bool {
	if !mgr.markClosing() {
		return false
	}
	mgr.quitSource.CompareAndSwap(int32(SrcNone), int32(SrcProxyQuit))
	if clientIO := mgr.loadClientIO(); clientIO != nil {
		// Interrupt in-flight I/O and let the normal connection teardown release buffers.
		// Closing the PacketIO here may race with ExecuteCmd() flushing to the client.
		if err := clientIO.GracefulClose(); err != nil && !pnet.IsDisconnectError(err) {
			mgr.logger().Warn("force close client IO error", zap.Error(err))
		}
	}
	if snap := mgr.backendSnap.Load(); snap != nil && snap.io != nil {
		// ExecuteCmd may be blocked reading a backend that keeps its TCP connection open.
		// Interrupt that read so the normal connection teardown can finish.
		if err := snap.io.GracefulClose(); err != nil && !pnet.IsDisconnectError(err) {
			mgr.logger().Warn("force close backend IO error", zap.Error(err))
		}
	}
	return true
}

func (mgr *BackendConnManager) notifyRedirectResult(ctx context.Context, rs *redirectResult) {
	if rs == nil {
		return
	}
	eventReceiver := mgr.getEventReceiver()
	if eventReceiver == nil {
		return
	}
	if rs.err != nil {
		err := eventReceiver.OnRedirectFail(rs.from, rs.to, mgr)
		mgr.logger().Warn("redirect connection failed", zap.String("from", rs.from), zap.String("to", rs.to),
			zap.String("redirect_err", redact.ErrorMessage(rs.err.Error(), config.RedactInfoLogOn)),
			zap.NamedError("notify_err", err))
	} else {
		err := eventReceiver.OnRedirectSucceed(rs.from, rs.to, mgr)
		mgr.logger().Debug("redirect connection succeeds", zap.String("from", rs.from),
			zap.String("to", rs.to), zap.Duration("lifetime", time.Since(mgr.createTime)), zap.NamedError("notify_err", err))
	}
}

// GracefulClose waits for the end of the transaction and closes the session.
func (mgr *BackendConnManager) GracefulClose() {
	if mgr.closeStatus.CompareAndSwap(statusActive, statusNotifyClose) {
		mgr.signalReceived <- signalTypeGracefulClose
	}
}

// InTxn reports whether the session is in a transaction.
// A connection whose state cannot be observed is reported as in a transaction,
// so memory shedding closes confirmed non-transaction sessions first.
func (mgr *BackendConnManager) InTxn() bool {
	if mgr == nil || mgr.readingCmd.Load() || !mgr.processLock.TryLock() {
		return true
	}
	defer mgr.processLock.Unlock()
	if mgr.closeStatus.Load() != statusActive || mgr.cmdProcessor == nil {
		return true
	}
	return !mgr.cmdProcessor.finishedTxn()
}

func (mgr *BackendConnManager) tryGracefulClose(ctx context.Context) {
	if mgr.closeStatus.Load() != statusNotifyClose || ctx.Err() != nil || mgr.readingCmd.Load() {
		return
	}
	if !mgr.cmdProcessor.finishedTxn() {
		return
	}
	mgr.quitSource.CompareAndSwap(int32(SrcNone), int32(SrcProxyQuit))
	// Closing clientIO will cause the whole connection to be closed.
	if clientIO := mgr.loadClientIO(); clientIO != nil {
		if err := clientIO.GracefulClose(); err != nil {
			mgr.logger().Warn("graceful close client IO error", zap.Error(err))
		}
	}
	mgr.closeStatus.CompareAndSwap(statusNotifyClose, statusClosing)
}

<<<<<<< HEAD
func (mgr *BackendConnManager) checkBackendActive() {
	// Skip this round when a command or migration holds the lock. The probe reads the
	// backend connection, so it must not overlap ExecuteCmd. applyHealthPolicy already
	// ran and does not take this lock.
	if !mgr.processLock.TryLock() {
		return
	}
	defer mgr.processLock.Unlock()

	if mgr.closeStatus.Load() >= statusNotifyClose {
		return
	}
	snap := mgr.backendSnap.Load()
	if snap == nil || snap.backend == nil || snap.io == nil {
		return
	}
	now := time.Now()
	interval := mgr.config.CheckBackendInterval
	if !snap.backend.Healthy() {
		interval = mgr.config.UnhealthyCheckBackendInterval
	}
	if mgr.lastActiveTime.Add(interval).After(now) {
		return
	}
	backendIO := snap.io
	active, err := backendIO.IsPeerActive()
	if !active {
		mgr.logger.Info("backend connection is closed, close client connection",
			zap.String("client_addr", mgr.ClientAddr()),
			zap.Stringer("backend_addr", backendIO.RemoteAddr()),
			zap.Bool("backend_healthy", snap.backend.Healthy()),
			zap.Error(err))
		// A deadline from ForceClose must not replace SrcProxyQuit.
		mgr.quitSource.CompareAndSwap(int32(SrcNone), int32(SrcBackendNetwork))
		if clientIO := mgr.loadClientIO(); clientIO != nil {
			if err := clientIO.GracefulClose(); err != nil {
				mgr.logger.Warn("graceful close client IO error", zap.Error(err))
			}
		}
		mgr.closeStatus.CompareAndSwap(statusActive, statusClosing)
	} else {
		mgr.lastActiveTime = now
	}
}

// CheckBackend applies the current health policy and probes an idle backend connection when due.
// It never waits for SQL execution or migration to release processLock.
=======
// CheckBackend applies the current backend keepalive policy.
// It does not read the backend socket and does not wait for processLock.
>>>>>>> 6ca0c4b7 (proxy: close connections when the peer TCP connection shuts down (#1457))
func (mgr *BackendConnManager) CheckBackend() {
	mgr.applyHealthPolicy()
}

func (mgr *BackendConnManager) ClientAddr() string {
	clientIO := mgr.loadClientIO()
	if clientIO == nil {
		return ""
	}
	return clientIO.RemoteAddr().String()
}

func (mgr *BackendConnManager) ServerAddr() string {
	if backendIO := mgr.loadBackendIO(); backendIO != nil {
		return backendIO.RemoteAddr().String()
	}
	return ""
}

func (mgr *BackendConnManager) ClientInBytes() uint64 {
	clientIO := mgr.loadClientIO()
	if clientIO == nil {
		return 0
	}
	return clientIO.InBytes()
}

func (mgr *BackendConnManager) ClientOutBytes() uint64 {
	clientIO := mgr.loadClientIO()
	if clientIO == nil {
		return 0
	}
	return clientIO.OutBytes()
}

func (mgr *BackendConnManager) QuitSource() ErrorSource {
	return ErrorSource(mgr.quitSource.Load())
}

func (mgr *BackendConnManager) SetValue(key, val any) {
	mgr.ctxmap.Lock()
	mgr.ctxmap.m[key] = val
	mgr.ctxmap.Unlock()
}

func (mgr *BackendConnManager) Value(key any) any {
	mgr.ctxmap.Lock()
	v := mgr.ctxmap.m[key]
	mgr.ctxmap.Unlock()
	return v
}

// Close releases all resources.
func (mgr *BackendConnManager) Close() error {
	// BackendConnMgr may close even before connecting, so protect the members with a lock.
	mgr.processLock.Lock()
	defer func() {
		mgr.processLock.Unlock()
		// Wait out of the lock to avoid deadlock.
		mgr.wg.Wait()
	}()
	if mgr.closeStatus.Load() >= statusClosed {
		return nil
	}

	mgr.closeStatus.Store(statusClosing)
	if mgr.cancelFunc != nil {
		mgr.cancelFunc()
		mgr.cancelFunc = nil
	}

	// OnConnClose may read ServerAddr(), so call it before closing the backend connection.
	handErr := mgr.handshakeHandler.OnConnClose(mgr, mgr.QuitSource())

	var connErr error
	snap := mgr.backendSnap.Swap(nil)
	if snap != nil && snap.io != nil {
		connErr = snap.io.Close()
	}

	eventReceiver := mgr.getEventReceiver()
	if eventReceiver != nil {
		// Notify the receiver if there's any event.
		select {
		case rs := <-mgr.redirectResCh:
			mgr.notifyRedirectResult(context.Background(), rs)
		default:
		}
		// The connection may have just received the redirecting signal.
		if snap != nil && snap.backend != nil {
<<<<<<< HEAD
			if err := eventReceiver.OnConnClosed(snap.backend.Addr(), mgr); err != nil {
				mgr.logger.Error("close connection error", zap.String("backend_addr", snap.backend.Addr()), zap.NamedError("notify_err", err))
=======
			if err := eventReceiver.OnConnClosed(snap.backend.ID(), mgr); err != nil {
				mgr.logger().Error("close connection error", zap.String("backend_id", snap.backend.ID()),
					zap.String("backend_addr", snap.backend.Addr()), zap.NamedError("notify_err", err))
>>>>>>> 6ca0c4b7 (proxy: close connections when the peer TCP connection shuts down (#1457))
			}
		}
	}
	// Maybe it's unexpectedly closing without a QUIT command, explicitly add one.
	if mgr.cpt != nil && !reflect.ValueOf(mgr.cpt).IsNil() {
		mgr.cpt.Capture([]byte{pnet.ComQuit.Byte()}, time.Now(), mgr.connectionID, nil)
	}
	mgr.closeStatus.Store(statusClosed)
	metrics.ConnLifetimeHistogram.Observe(time.Since(mgr.createTime).Seconds())
	return errors.Collect(ErrCloseConnMgr, connErr, handErr)
}

// publishBackend replaces the current connection and backend together.
// NOTE: processLock should be held before calling this function.
func (mgr *BackendConnManager) publishBackend(io pnet.PacketIO, backend router.BackendInst) {
	mgr.peer.Lock()
	mgr.backendSnap.Store(&backendSnap{io: io, backend: backend})
	mgr.peer.pendingClose = nil
	mgr.peer.Unlock()
	// ForceClose may have run while dialing, before this socket was published.
	// Store before checking closeStatus so either this path or ForceClose wakes it.
	if mgr.closeStatus.Load() >= statusClosing {
		if err := io.GracefulClose(); err != nil && !pnet.IsDisconnectError(err) {
			mgr.logger().Warn("force close newly connected backend IO error", zap.Error(err))
		}
	}
}

// watchBackend starts watching only after authentication and session restoration finish.
func (mgr *BackendConnManager) watchBackend(io pnet.PacketIO) {
	if io == nil || mgr.config.PeerPoller == nil || mgr.closeStatus.Load() >= statusClosing {
		return
	}
	io.WatchPeerDisconnect(mgr.config.PeerPoller, func(cause peeractive.PeerClose) { mgr.onBackendDisconnect(io, cause) })
}

// loadClientIO returns the client PacketIO published by Connect.
func (mgr *BackendConnManager) loadClientIO() pnet.PacketIO {
	clientIO := mgr.clientIO.Load()
	if clientIO == nil {
		return nil
	}
	return *clientIO
}

func (mgr *BackendConnManager) loadBackendIO() pnet.PacketIO {
	snap := mgr.backendSnap.Load()
	if snap == nil {
		return nil
	}
	return snap.io
}

// applyHealthPolicy applies keepalive from the published snapshot.
// It does not take processLock.
func (mgr *BackendConnManager) applyHealthPolicy() {
	if mgr.closeStatus.Load() >= statusClosing {
		return
	}
	snap := mgr.backendSnap.Load()
	if snap == nil || snap.backend == nil || snap.io == nil {
		return
	}

	cfg := mgr.config.HealthyKeepAlive
	healthy := snap.backend.Healthy()
	if !healthy {
		cfg = mgr.config.UnhealthyKeepAlive
	}
	if err := snap.io.SetKeepalive(cfg); err != nil {
		mgr.logger().Warn("failed to set keepalive", zap.Stringer("backend_addr", snap.io.RemoteAddr()),
			zap.Bool("backend_healthy", healthy), zap.Error(err))
	}
}

func (mgr *BackendConnManager) setQuitSourceByErr(err error) {
	if err == nil {
		return
	}
	// The source may already be set.
	// E.g. quitSource is set before TiProxy shuts down and client connection error is caused by shutdown instead of network.
	mgr.quitSource.CompareAndSwap(int32(SrcNone), int32(Error2Source(err)))
}

func (mgr *BackendConnManager) logger() *zap.Logger {
	return mgr.lg.Load()
}

// UpdateLogger add fields to the logger.
// Callers that also mutate session state hold processLock. The pointer is published
// atomically, so a disconnect callback can load it without waiting for that lock.
func (mgr *BackendConnManager) UpdateLogger(fields ...zap.Field) {
	mgr.lg.Store(mgr.logger().With(fields...))
}

// ConnInfo returns detailed info of the connection, which should not be logged too many times.
// Be careful about deadlocks.
func (mgr *BackendConnManager) ConnInfo() []zap.Field {
	mgr.processLock.Lock()
	var fields []zap.Field
	if mgr.authenticator != nil {
		fields = mgr.authenticator.ConnInfo()
	}
	mgr.processLock.Unlock()
	fields = append(fields, zap.String("backend_addr", mgr.ServerAddr()),
		zap.Time("create_time", mgr.createTime),
		zap.Time("last_active_time", mgr.lastActiveTime))
	return fields
}

func (mgr *BackendConnManager) onClientDisconnect(cause peeractive.PeerClose) {
	// Record the source before aborting. The backend close reaches the same
	// watcher, so the source distinguishes it from a backend failure.
	if mgr.quitSource.CompareAndSwap(int32(SrcNone), int32(SrcClientNetwork)) {
		mgr.logger().Info("client connection is closed, close backend connection",
			zap.String("backend_addr", mgr.ServerAddr()),
			zap.Stringer("peer_close", cause))
	}
	// Publish shutdown before loading the backend to abort. A concurrent
	// publishBackend either sees shutdown or publishes the socket we abort.
	mgr.markClosing()
	mgr.abortBackend()
	// FIN does not interrupt writes to the client. ForceClose now skips this
	// session, so wake any blocked write without releasing its buffers.
	if clientIO := mgr.loadClientIO(); clientIO != nil {
		if err := clientIO.GracefulClose(); err != nil && !pnet.IsDisconnectError(err) {
			mgr.logger().Warn("interrupt client IO after disconnect failed", zap.Error(err))
		}
	}
}

func (mgr *BackendConnManager) onBackendDisconnect(io pnet.PacketIO, cause peeractive.PeerClose) {
	// Hold peer across the close. publishBackend changes the socket under the same
	// lock, so a shutdown of the previous socket cannot close the migrated session.
	// Do not take processLock here: the watcher is shared by every session.
	mgr.peer.Lock()
	defer mgr.peer.Unlock()
	snap := mgr.backendSnap.Load()
	if snap == nil || snap.io != io {
		return
	}
	mgr.peer.pendingClose = &cause
	// TiDB may send an OK for COMMIT during graceful shutdown, or an ERR during
	// panic recovery, before closing the connection. The watcher may observe FIN
	// before the response is forwarded, so defer closing the client to finishCommand.
	// A client shutdown aborts the backend and is recorded in quitSource; closing the
	// client here would turn that read into a proxy shutdown.
	if mgr.peer.inCommand || mgr.quitSource.Load() == int32(SrcClientNetwork) {
		return
	}
	mgr.closeClientFromBackend(cause)
}

// finishCommand runs before processLock is released. A backend shutdown during the
// command is applied here, after the response has been forwarded.
func (mgr *BackendConnManager) finishCommand(cmd pnet.Command, err *error) {
	if cmd == pnet.ComQuit {
		// Unwatch cannot stop a callback already in progress. Keep inCommand set
		// until teardown so a late backend close is still treated as expected.
		return
	}
	mgr.peer.Lock()
	mgr.peer.inCommand = false
	cause := mgr.peer.pendingClose
	mgr.peer.Unlock()
	if cause == nil {
		return
	}
	mgr.closeClientFromBackend(*cause)
	// A MySQL error leaves the session open. The backend TCP connection will not.
	// Keep a client disconnect that already explains the failure.
	if *err == nil || pnet.IsMySQLError(*err) {
		*err = ErrClosing
	}
}

func (mgr *BackendConnManager) closeClientFromBackend(cause peeractive.PeerClose) {
	// A backend shutdown also ends any graceful wait for the transaction to finish.
	if !mgr.markClosing() {
		return
	}
	mgr.quitSource.CompareAndSwap(int32(SrcNone), int32(SrcBackendNetwork))
	addr := ""
	healthy := true
	if snap := mgr.backendSnap.Load(); snap != nil {
		if snap.io != nil && snap.io.RemoteAddr() != nil {
			addr = snap.io.RemoteAddr().String()
		}
		if snap.backend != nil {
			healthy = snap.backend.Healthy()
		}
	}
	mgr.logger().Info("backend connection is closed, close client connection",
		zap.String("backend_addr", addr), zap.Bool("backend_healthy", healthy),
		zap.Stringer("peer_close", cause))
	if clientIO := mgr.loadClientIO(); clientIO != nil {
		if err := clientIO.GracefulClose(); err != nil && !pnet.IsDisconnectError(err) {
			mgr.logger().Warn("graceful close client IO error", zap.Error(err))
		}
	}
}

func (mgr *BackendConnManager) abortBackend() {
	snap := mgr.backendSnap.Load()
	if snap == nil || snap.io == nil {
		return
	}
	if err := snap.io.Abort(); err != nil && !errors.Is(err, net.ErrClosed) && !pnet.IsDisconnectError(err) {
		mgr.logger().Warn("abort backend connection failed", zap.Error(err))
	}
}
