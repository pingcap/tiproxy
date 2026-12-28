// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package proxy

import (
	"context"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/errors"
	"github.com/pingcap/tiproxy/pkg/balance/router"
	"github.com/pingcap/tiproxy/pkg/manager/cert"
	"github.com/pingcap/tiproxy/pkg/manager/id"
	"github.com/pingcap/tiproxy/pkg/metrics"
	"github.com/pingcap/tiproxy/pkg/proxy/backend"
	"github.com/pingcap/tiproxy/pkg/proxy/client"
	"github.com/pingcap/tiproxy/pkg/proxy/keepalive"
	pnet "github.com/pingcap/tiproxy/pkg/proxy/net"
	"github.com/pingcap/tiproxy/pkg/proxy/peeractive"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/capture"
	"github.com/pingcap/tiproxy/pkg/util/netutil"
	"github.com/pingcap/tiproxy/pkg/util/waitgroup"
	"go.uber.org/zap"
)

type serverState struct {
	sync.RWMutex
	healthyKeepAlive   config.KeepAlive
	unhealthyKeepAlive config.KeepAlive
	clients            map[uint64]*client.ClientConnection
	publicEndpoints    []*net.IPNet
	// proxyProtocolNetworks is empty when any peer may send a PROXY header.
	proxyProtocolNetworks []*net.IPNet
	maxConnections        uint64
	connBufferSize        int
	requireBackendTLS     bool
	tcpKeepAlive          bool
	proxyProtocol         bool
	gracefulWait          int // graceful-wait-before-shutdown
	gracefulClose         int // graceful-close-conn-timeout
}

type BackendDialer interface {
	DialContext(ctx context.Context, network, addr, clusterName string) (net.Conn, error)
}

type SQLServer struct {
	listeners  []net.Listener
	addrs      []string
	logger     *zap.Logger
	certMgr    *cert.CertManager
	idMgr      *id.IDManager
	connMemory connMemory
	health     connAcceptor
	hsHandler  backend.HandshakeHandler
	peerPoller *peeractive.Poller
	cpt        capture.Capture
	meter      backend.Meter
	dialer     BackendDialer
	wg         waitgroup.WaitGroup
	cancelFunc context.CancelFunc
	// shuttingDown is set at the beginning of PreClose. The connections report it to the clients
	// on COM_PING, just like TiDB does.
	shuttingDown atomic.Bool

	mu serverState
}

// connAcceptor reports whether the proxy should reject new connections and
// provides a reason for the reject log. Satisfied by *health.Manager; defined
// here so the proxy package does not depend on the health package.
type connAcceptor interface {
	RejectConns() (bool, string)
}

// connMemory tracks the estimated memory of connections and reports how much to release.
// Satisfied by *memory.MemManager.
type connMemory interface {
	UpdateConnBufferMemory(delta int64)
	MemoryToRelease() int64
}

type memoryConn interface {
	CheckBackend()
	EstimatedMem() int64
	InTxn() bool
	ForceClose() bool
}

func (s *SQLServer) shedConnections(clients []memoryConn) {
	if s.connMemory == nil || len(clients) == 0 {
		return
	}
	need := s.connMemory.MemoryToRelease()
	if need <= 0 {
		return
	}
	// Most rounds finish during this pass, so later connections are not inspected.
	outsideTxn, selected := s.closeConns(clients, need, true)
	// Connections already closed above are ignored by ForceClose.
	var inTxn int
	if left := need - selected; left > 0 {
		var mem int64
		inTxn, mem = s.closeConns(clients, left, false)
		selected += mem
	}
	if outsideTxn+inTxn > 0 {
		s.logger.Info("close connections to reduce memory",
			zap.Int("outside_txn", outsideTxn),
			zap.Int("in_txn", inTxn),
			zap.Int64("estimated_memory_to_release", selected))
	}
}

func (s *SQLServer) closeConns(conns []memoryConn, need int64, skipInTxn bool) (int, int64) {
	closed := 0
	var selected int64
	for _, conn := range conns {
		if selected >= need {
			break
		}
		if skipInTxn && conn.InTxn() {
			continue
		}
		if !conn.ForceClose() {
			continue
		}
		selected += conn.EstimatedMem()
		closed++
	}
	return closed, selected
}

// NewSQLServer creates a new SQLServer.
func NewSQLServer(logger *zap.Logger, cfg *config.Config, certMgr *cert.CertManager, idMgr *id.IDManager, cpt capture.Capture,
	meter backend.Meter, hsHandler backend.HandshakeHandler, connMemory connMemory, health connAcceptor) (*SQLServer, error) {
	var err error
	s := &SQLServer{
		logger:     logger,
		certMgr:    certMgr,
		idMgr:      idMgr,
		connMemory: connMemory,
		health:     health,
		hsHandler:  hsHandler,
		cpt:        cpt,
		meter:      meter,
		mu: serverState{
			clients: make(map[uint64]*client.ClientConnection),
		},
	}

	s.reset(cfg)

	s.addrs, err = cfg.Proxy.GetSQLAddrs()
	if err != nil {
		return nil, err
	}
	s.listeners = make([]net.Listener, len(s.addrs))
	for i, addr := range s.addrs {
		s.listeners[i], err = net.Listen("tcp", addr)
		if err != nil {
			return nil, err
		}
		s.addrs[i] = s.listeners[i].Addr().String()
	}

	return s, nil
}

func (s *SQLServer) reset(cfg *config.Config) {
	cidrList, parseErr := netutil.ParseCIDRList(cfg.Proxy.PublicEndpoints)
	if parseErr != nil {
		s.logger.Warn("failed to parse public endpoints", zap.Error(parseErr))
	}
	nets, netErr := cfg.Proxy.ParseProxyProtocolNetworks()
	if netErr != nil {
		// Check rejects this before a reload is applied. Keep the previous list so a
		// bad reload cannot fall open to any peer.
		s.logger.Warn("failed to parse proxy-protocol-networks, keeping the previous list", zap.Error(netErr))
	}
	s.mu.Lock()
	s.mu.tcpKeepAlive = cfg.Proxy.FrontendKeepalive.Enabled
	s.mu.maxConnections = cfg.Proxy.MaxConnections
	s.mu.requireBackendTLS = cfg.Security.RequireBackendTLS
	s.mu.proxyProtocol = cfg.Proxy.ProxyProtocol != ""
	if netErr == nil {
		s.mu.proxyProtocolNetworks = nets
	}
	s.mu.gracefulWait = cfg.Proxy.GracefulWaitBeforeShutdown
	s.mu.gracefulClose = cfg.Proxy.GracefulCloseConnTimeout
	s.mu.healthyKeepAlive = cfg.Proxy.BackendHealthyKeepalive
	s.mu.unhealthyKeepAlive = cfg.Proxy.BackendUnhealthyKeepalive
	s.mu.connBufferSize = cfg.Proxy.ConnBufferSize
	s.mu.publicEndpoints = cidrList
	s.mu.Unlock()
}

func (s *SQLServer) SetBackendDialer(dialer BackendDialer) {
	s.dialer = dialer
}

func (s *SQLServer) Run(ctx context.Context, cfgch <-chan *config.Config) {
	// Create another context because it still needs to run after graceful shutdown.
	ctx, s.cancelFunc = context.WithCancel(context.Background())

	// Create the watcher before accepting so the first connection cannot race a nil watcher.
	poller, err := peeractive.NewPoller(s.logger)
	if err != nil {
		s.logger.Warn("peer shutdown watcher is disabled", zap.Error(err))
	}
	s.peerPoller = poller
	if poller != nil {
		s.wg.RunWithRecover(func() {
			poller.Serve(ctx)
		}, nil, s.logger)
	}

	s.wg.RunWithRecover(func() {
		s.monitorBackendConnections(ctx)
	}, nil, s.logger)

	s.wg.RunWithRecover(func() {
		for {
			select {
			case <-ctx.Done():
				return
			case ach := <-cfgch:
				if ach == nil {
					// prevent panic on closing chan
					return
				}
				s.reset(ach)
			}
		}
	}, nil, s.logger)

	for i := range s.listeners {
		j := i
		s.wg.Run(func() {
			for {
				select {
				case <-ctx.Done():
					return
				default:
					conn, err := s.listeners[j].Accept()
					if err != nil {
						if errors.Is(err, net.ErrClosed) {
							return
						}

						s.logger.Error("accept failed", zap.Error(err))
						continue
					}

					s.wg.RunWithRecover(func() { s.onConn(ctx, conn, s.addrs[j]) }, nil, s.logger)
				}
			}
		}, s.logger)
	}
}

func (s *SQLServer) monitorBackendConnections(ctx context.Context) {
	ticker := time.NewTicker(backend.TickerInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.mu.RLock()
			clients := make([]memoryConn, 0, len(s.mu.clients))
			for _, conn := range s.mu.clients {
				clients = append(clients, conn)
			}
			s.mu.RUnlock()

			// Do not hold the server lock while touching sockets. Closing a connection
			// may concurrently remove it from s.mu.clients.
			s.shedConnections(clients)
			for _, conn := range clients {
				conn.CheckBackend()
			}
		}
	}
}

func (s *SQLServer) onConn(ctx context.Context, conn net.Conn, addr string) {
	if s.rejectConn(conn) {
		return
	}

	tcpKeepAlive, logger, connID, clientConn := func() (bool, *zap.Logger, uint64, *client.ClientConnection) {
		s.mu.Lock()
		defer s.mu.Unlock()

		// Serialize admission with Close's snapshot: it either interrupts this
		// connection or cancellation prevents the connection from being added.
		if ctx.Err() != nil {
			s.logger.Debug("reject connection during shutdown", zap.Error(conn.Close()))
			return false, nil, 0, nil
		}

		conns := uint64(len(s.mu.clients))
		maxConns := s.mu.maxConnections
		// 'maxConns == 0' => unlimited connections
		if maxConns != 0 && conns >= maxConns {
			metrics.RejectConnCounter.WithLabelValues("max_connections").Inc()
			s.logger.Warn("too many connections", zap.Uint64("max connections", maxConns), zap.Stringer("client_addr", conn.RemoteAddr()), zap.Error(conn.Close()))
			return false, nil, 0, nil
		}

		connID := s.idMgr.NewID()
		logger := s.logger.With(zap.Uint64("connID", connID), zap.String("client_addr", conn.RemoteAddr().String()),
			zap.String("addr", addr))
		clientConn := client.NewClientConnection(logger.Named("conn"), conn, s.certMgr.ServerSQLTLS(), s.certMgr.SQLTLS(),
			s.hsHandler, s.cpt, connID, addr, &backend.BCConfig{
				ProxyProtocol:         s.mu.proxyProtocol,
				ProxyProtocolNetworks: s.mu.proxyProtocolNetworks,
				RequireBackendTLS:     s.mu.requireBackendTLS,
				GetBackendTLSConfig:   s.certMgr.SQLTLS,
				HealthyKeepAlive:      s.mu.healthyKeepAlive,
				UnhealthyKeepAlive:    s.mu.unhealthyKeepAlive,
				ConnBufferSize:        s.mu.connBufferSize,
				FromPublicEndpoints:   s.fromPublicEndpoint,
				ShuttingDown:          s.shuttingDown.Load,
				PeerPoller:            s.peerPoller,
				DialContext: func(ctx context.Context, backendInst router.BackendInst, addr string) (net.Conn, error) {
					if s.dialer != nil {
						return s.dialer.DialContext(ctx, "tcp", addr, backendInst.ClusterName())
					}
					var dialer net.Dialer
					return dialer.DialContext(ctx, "tcp", addr)
				},
			}, s.meter)
		s.mu.clients[connID] = clientConn
		if s.connMemory != nil {
			connBufferMemDelta := clientConn.EstimatedMem()
			s.connMemory.UpdateConnBufferMemory(connBufferMemDelta)
		}
		logger.Debug("new connection", zap.Bool("proxy-protocol", s.mu.proxyProtocol), zap.Bool("require_backend_tls", s.mu.requireBackendTLS))
		return s.mu.tcpKeepAlive, logger, connID, clientConn
	}()

	if clientConn == nil {
		return
	}

	metrics.ConnGauge.Inc()
	metrics.CreateConnCounter.Inc()

	defer func() {
		s.mu.Lock()
		delete(s.mu.clients, connID)
		s.mu.Unlock()
		if err := clientConn.Close(); err != nil && !pnet.IsDisconnectError(err) {
			logger.Error("close connection fails", zap.Error(err))
		} else {
			logger.Debug("connection closed")
		}
		if s.connMemory != nil {
			s.connMemory.UpdateConnBufferMemory(-clientConn.EstimatedMem())
		}
		metrics.ConnGauge.Dec()
	}()

	if err := keepalive.SetKeepalive(conn, config.KeepAlive{Enabled: tcpKeepAlive}); err != nil {
		logger.Warn("failed to set tcp keep alive option", zap.Error(err))
	}

	clientConn.Run(ctx)
}

func (s *SQLServer) rejectConn(conn net.Conn) bool {
	if s.health == nil {
		return false
	}
	if reject, reason := s.health.RejectConns(); reject {
		metrics.RejectConnCounter.WithLabelValues("memory").Inc()
		s.logger.Warn("reject connection",
			zap.String("reason", reason),
			zap.Stringer("client_addr", conn.RemoteAddr()),
			zap.Error(conn.Close()))
		return true
	}
	return false
}

func (s *SQLServer) fromPublicEndpoint(addr net.Addr) bool {
	if addr == nil || reflect.ValueOf(addr).IsNil() {
		return false
	}
	s.mu.RLock()
	publicEndpoints := s.mu.publicEndpoints
	s.mu.RUnlock()
	ip, err := netutil.NetAddr2IP(addr)
	if err != nil {
		s.logger.Warn("failed to check public endpoint", zap.Any("addr", addr), zap.Error(err))
		return false
	}
	contains, err := netutil.CIDRContainsIP(publicEndpoints, ip)
	if err != nil {
		s.logger.Warn("failed to check public endpoint", zap.Any("ip", ip), zap.Error(err))
		return false
	}
	if contains {
		return true
	}
	// The public NLB may enable preserveIP, and the incoming address is the client address, which may be a public address.
	// Even if the private NLB enables preserveIP, the client address is still a private address.
	return !netutil.IsPrivate(ip)
}

func (s *SQLServer) PreClose() {
	// Step 1: HTTP status returns unhealthy so that NLB takes this instance offline and then new connections won't come.
	// COM_PING also reports an error from now on so that the clients know this instance is draining.
	s.shuttingDown.Store(true)
	s.mu.Lock()
	gracefulWait := s.mu.gracefulWait
	s.mu.Unlock()
	s.logger.Info("SQL server prepares for shutdown", zap.Int("graceful_wait", gracefulWait))
	if gracefulWait > 0 {
		time.Sleep(time.Duration(gracefulWait) * time.Second)
	}

	// Step 2: reject new connections
	for i := range s.listeners {
		if err := s.listeners[i].Close(); err != nil {
			s.logger.Warn("closing listener fails", zap.Error(err))
		}
	}

	// Step 3: gracefully waiting for connections to finish the current transactions
	s.mu.Lock()
	gracefulClose := s.mu.gracefulClose
	s.logger.Info("SQL server is shutting down", zap.Int("graceful_close", gracefulClose), zap.Int("conn_count", len(s.mu.clients)))
	if gracefulClose <= 0 {
		s.mu.Unlock()
		return
	}
	for _, conn := range s.mu.clients {
		conn.GracefulClose()
	}
	s.mu.Unlock()

	timer := time.NewTimer(time.Duration(gracefulClose) * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			return
		case <-time.After(100 * time.Millisecond):
			s.mu.RLock()
			allClosed := len(s.mu.clients) == 0
			s.mu.RUnlock()
			if allClosed {
				return
			}
		}
	}
}

// Close closes the server.
func (s *SQLServer) Close() error {
	if s.cancelFunc != nil {
		s.cancelFunc()
		s.cancelFunc = nil
	}

	s.mu.RLock()
	clients := make([]*client.ClientConnection, 0, len(s.mu.clients))
	for _, conn := range s.mu.clients {
		clients = append(clients, conn)
	}
	s.mu.RUnlock()

	s.logger.Info("force closing connections", zap.Int("conn_count", len(clients)))
	for _, conn := range clients {
		// Interrupt I/O only. onConn releases PacketIO buffers after Run exits;
		// reclaiming them here would race with an in-flight read or write.
		conn.ForceClose()
	}

	s.wg.Wait()
	return nil
}
