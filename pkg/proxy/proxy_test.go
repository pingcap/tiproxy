// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package proxy

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/errors"
	"github.com/pingcap/tiproxy/lib/util/logger"
	"github.com/pingcap/tiproxy/lib/util/waitgroup"
	"github.com/pingcap/tiproxy/pkg/balance/router"
	"github.com/pingcap/tiproxy/pkg/manager/cert"
	"github.com/pingcap/tiproxy/pkg/manager/id"
	"github.com/pingcap/tiproxy/pkg/metrics"
	"github.com/pingcap/tiproxy/pkg/proxy/backend"
	"github.com/pingcap/tiproxy/pkg/proxy/client"
	pnet "github.com/pingcap/tiproxy/pkg/proxy/net"
	"github.com/stretchr/testify/require"
)

func TestCreateConn(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	cfg := &config.Config{}
	certManager := cert.NewCertManager()
	require.NoError(t, certManager.Init(cfg, lg, nil))
	server, err := NewSQLServer(lg, cfg, certManager, id.NewIDManager(), nil, &mockHsHandler{}, nil, nil)
	require.NoError(t, err)
	server.Run(context.Background(), nil)
	defer func() {
		server.PreClose()
		require.NoError(t, server.Close())
	}()

	createConn := func() net.Conn {
		conn, err := net.Dial("tcp", server.listeners[0].Addr().String())
		require.NoError(t, err)
		return conn
	}
	checkMetrics := func(totalConns, createConns int) {
		require.Eventually(t, func() bool {
			connGauge, err := metrics.ReadGauge(metrics.ConnGauge)
			require.NoError(t, err)
			if totalConns != int(connGauge) {
				return false
			}
			connCounter, err := metrics.ReadCounter(metrics.CreateConnCounter)
			require.NoError(t, err)
			return createConns == connCounter
		}, time.Second, 10*time.Millisecond)
	}

	checkMetrics(0, 0)
	conn1 := createConn()
	checkMetrics(1, 1)
	conn2 := createConn()
	checkMetrics(2, 2)
	require.NoError(t, conn1.Close())
	checkMetrics(1, 2)
	require.NoError(t, conn2.Close())
	checkMetrics(0, 2)
}

func TestRejectConnByMemory(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	certManager := cert.NewCertManager()
	require.NoError(t, certManager.Init(&config.Config{}, lg, nil))
	memUsage := &mockMemUsageProvider{reject: true}
	server, err := NewSQLServer(lg, &config.Config{}, certManager, id.NewIDManager(), nil, &mockHsHandler{}, memUsage, memUsage)
	require.NoError(t, err)
	server.Run(context.Background(), nil)
	defer func() {
		server.PreClose()
		require.NoError(t, server.Close())
		certManager.Close()
	}()

	rejectBefore, err := metrics.ReadCounter(metrics.RejectConnCounter.WithLabelValues("memory"))
	require.NoError(t, err)
	createBefore, err := metrics.ReadCounter(metrics.CreateConnCounter)
	require.NoError(t, err)
	connGaugeBefore, err := metrics.ReadGauge(metrics.ConnGauge)
	require.NoError(t, err)

	conn, err := net.Dial("tcp", server.listeners[0].Addr().String())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	require.Eventually(t, func() bool {
		_ = conn.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		var buf [1]byte
		_, err := conn.Read(buf[:])
		return err != nil
	}, time.Second, 10*time.Millisecond)

	require.Eventually(t, func() bool {
		rejectAfter, err := metrics.ReadCounter(metrics.RejectConnCounter.WithLabelValues("memory"))
		require.NoError(t, err)
		createAfter, err := metrics.ReadCounter(metrics.CreateConnCounter)
		require.NoError(t, err)
		connGaugeAfter, err := metrics.ReadGauge(metrics.ConnGauge)
		require.NoError(t, err)
		return rejectAfter == rejectBefore+1 && createAfter == createBefore && connGaugeAfter == connGaugeBefore
	}, time.Second, 10*time.Millisecond)
}

func TestTrackConnBufferMemDelta(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	certManager := cert.NewCertManager()
	cfg := &config.Config{
		Proxy: config.ProxyServer{
			ProxyServerOnline: config.ProxyServerOnline{
				ConnBufferSize: 4096,
			},
		},
	}
	require.NoError(t, certManager.Init(cfg, lg, nil))
	memUsage := &mockMemUsageProvider{}
<<<<<<< HEAD
	server, err := NewSQLServer(lg, cfg, certManager, id.NewIDManager(), nil, &mockHsHandler{}, memUsage, memUsage)
=======
	closeStarted, finishClose := make(chan struct{}), make(chan struct{})
	var finishOnce sync.Once
	finish := func() { finishOnce.Do(func() { close(finishClose) }) }
	handler := &mockHsHandler{onConnClose: func(backend.ConnContext, backend.ErrorSource) error {
		close(closeStarted)
		<-finishClose
		return nil
	}}
	server, err := NewSQLServer(lg, cfg, certManager, id.NewIDManager(), nil, nil, handler, memUsage, memUsage)
>>>>>>> b3fe82de (*: Close connections when memory keeps growing after rejecting connections (#1451))
	require.NoError(t, err)
	server.Run(context.Background(), nil)
	defer func() {
		server.PreClose()
		require.NoError(t, server.Close())
		certManager.Close()
	}()
	defer finish()

	conn, err := net.Dial("tcp", server.listeners[0].Addr().String())
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return memUsage.connBufferMemDelta.Load() == int64(cfg.Proxy.ConnBufferSize*2)
	}, time.Second, 10*time.Millisecond)

	// Even a client stuck in the handshake must be interrupted by memory shedding.
	memUsage.toRelease.Store(1)
	server.mu.RLock()
	clients := make([]memoryConn, 0, len(server.mu.clients))
	for _, cc := range server.mu.clients {
		clients = append(clients, cc)
	}
	server.mu.RUnlock()
	server.shedConnections(clients)
	select {
	case <-closeStarted:
	case <-time.After(time.Second):
		t.Fatal("handshake was not interrupted")
	}
	require.False(t, clients[0].ForceClose())
	// Teardown is still running: no buffer charge has been returned yet.
	require.Equal(t, int64(8192), memUsage.connBufferMemDelta.Load())
	server.shedConnections(clients)
	require.Equal(t, int64(8192), memUsage.connBufferMemDelta.Load())
	// A config reload must not change the charge returned for this connection.
	cfg.Proxy.ConnBufferSize *= 2
	server.reset(cfg)

	finish()
	require.NoError(t, conn.Close())
	require.Eventually(t, func() bool {
		return memUsage.connBufferMemDelta.Load() == 0
	}, time.Second, 10*time.Millisecond)
}

func TestGracefulCloseConn(t *testing.T) {
	// Graceful shutdown finishes immediately if there's no connection.
	lg, _ := logger.CreateLoggerForTest(t)
	hsHandler := backend.NewDefaultHandshakeHandler(nil)
	cfg := &config.Config{
		Proxy: config.ProxyServer{
			ProxyServerOnline: config.ProxyServerOnline{
				GracefulCloseConnTimeout: 10,
			},
		},
	}
	server, err := NewSQLServer(lg, cfg, nil, id.NewIDManager(), nil, hsHandler, nil, nil)
	require.NoError(t, err)
	finish := make(chan struct{})
	go func() {
		server.PreClose()
		require.NoError(t, server.Close())
		finish <- struct{}{}
	}()
	select {
	case <-time.After(time.Second):
		t.Fatal("timeout")
	case <-finish:
	}

	createClientConn := func() *client.ClientConnection {
		server.mu.Lock()
		go func() {
			conn, err := net.Dial("tcp", server.listeners[0].Addr().String())
			require.NoError(t, err)
			require.NoError(t, conn.Close())
		}()
		conn, err := server.listeners[0].Accept()
		require.NoError(t, err)
		clientConn := client.NewClientConnection(lg, conn, nil, nil, hsHandler, nil, 0, "", &backend.BCConfig{})
		server.mu.clients[1] = clientConn
		server.mu.Unlock()
		return clientConn
	}

	// Graceful shutdown will be blocked if there are alive connections.
	server, err = NewSQLServer(lg, cfg, nil, id.NewIDManager(), nil, hsHandler, nil, nil)
	require.NoError(t, err)
	clientConn := createClientConn()
	go func() {
		server.PreClose()
		finish <- struct{}{}
		require.NoError(t, server.Close())
	}()
	select {
	case <-time.After(300 * time.Millisecond):
	case <-finish:
		t.Fatal("should be blocked")
	}
	// Graceful shutdown finishes immediately when the connection finishes.
	server.mu.Lock()
	require.NoError(t, clientConn.Close())
	delete(server.mu.clients, 1)
	server.mu.Unlock()
	select {
	case <-time.After(time.Second):
		t.Fatal("timeout")
	case <-finish:
	}

	// Graceful shutdown will shut down after GracefulCloseConnTimeout.
	cfg.Proxy.GracefulCloseConnTimeout = 1
	server, err = NewSQLServer(lg, cfg, nil, id.NewIDManager(), nil, hsHandler, nil, nil)
	require.NoError(t, err)
	createClientConn()
	go func() {
		server.PreClose()
		require.NoError(t, server.Close())
		finish <- struct{}{}
	}()
	select {
	case <-time.After(2 * time.Second):
		t.Fatal("timeout")
	case <-finish:
	}
}

func TestGracefulShutDown(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	certManager := cert.NewCertManager()
	err := certManager.Init(&config.Config{}, lg, nil)
	require.NoError(t, err)
	cfg := &config.Config{
		Proxy: config.ProxyServer{
			ProxyServerOnline: config.ProxyServerOnline{
				GracefulWaitBeforeShutdown: 2,
				GracefulCloseConnTimeout:   10,
			},
		},
	}
	server, err := NewSQLServer(lg, cfg, certManager, id.NewIDManager(), nil, &mockHsHandler{}, nil, nil)
	require.NoError(t, err)
	server.Run(context.Background(), nil)

	var wg waitgroup.WaitGroup
	wg.Run(func() {
		// The listener should be open and handshake should proceed.
		_, port, err := net.SplitHostPort(server.listeners[0].Addr().String())
		require.NoError(t, err)
		mdb, err := sql.Open("mysql", fmt.Sprintf("root@tcp(localhost:%s)/test", port))
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			return mdb.Ping() != nil
		}, 3*time.Second, 10*time.Millisecond)
		require.ErrorContains(t, mdb.Ping(), "no router")
		// The listener should be closed after GracefulWaitBeforeShutdown.
		require.Eventually(t, func() bool {
			conn, err := net.Dial("tcp", server.listeners[0].Addr().String())
			if err == nil {
				require.NoError(t, conn.Close())
			}
			return err != nil
		}, 3*time.Second, 100*time.Millisecond)
	})
	server.PreClose()
	require.NoError(t, server.Close())
	wg.Wait()
}

// The connections report the shutdown to the clients on COM_PING, so the flag must be set
// at the beginning of PreClose, not after graceful-wait-before-shutdown.
func TestShuttingDownBeforeGracefulWait(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	cfg := &config.Config{
		Proxy: config.ProxyServer{
			ProxyServerOnline: config.ProxyServerOnline{
				GracefulWaitBeforeShutdown: 1,
			},
		},
	}
	server, err := NewSQLServer(lg, cfg, nil, id.NewIDManager(), nil, backend.NewDefaultHandshakeHandler(nil), nil, nil)
	require.NoError(t, err)
	require.False(t, server.shuttingDown.Load())

	var wg waitgroup.WaitGroup
	wg.Run(func() {
		server.PreClose()
	})
	require.Eventually(t, func() bool {
		return server.shuttingDown.Load()
	}, 500*time.Millisecond, 10*time.Millisecond)
	wg.Wait()
	require.NoError(t, server.Close())
}

func TestMultiAddr(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	certManager := cert.NewCertManager()
	err := certManager.Init(&config.Config{}, lg, nil)
	require.NoError(t, err)
	server, err := NewSQLServer(lg, &config.Config{
		Proxy: config.ProxyServer{
			Addr: "0.0.0.0:0,0.0.0.0:0",
		},
	}, certManager, id.NewIDManager(), nil, &mockHsHandler{}, nil, nil)
	require.NoError(t, err)
	server.Run(context.Background(), nil)

	require.Len(t, server.listeners, 2)
	for _, listener := range server.listeners {
		conn, err := net.Dial("tcp", listener.Addr().String())
		require.NoError(t, err)
		require.NoError(t, conn.Close())
	}

	server.PreClose()
	require.NoError(t, server.Close())
	certManager.Close()
}

func TestWatchCfg(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	hsHandler := backend.NewDefaultHandshakeHandler(nil)
	cfgch := make(chan *config.Config)
	server, err := NewSQLServer(lg, &config.Config{}, nil, id.NewIDManager(), nil, hsHandler, nil, nil)
	require.NoError(t, err)
	server.Run(context.Background(), cfgch)
	cfg := &config.Config{
		Proxy: config.ProxyServer{
			ProxyServerOnline: config.ProxyServerOnline{
				MaxConnections:           100,
				ConnBufferSize:           1024 * 1024,
				ProxyProtocol:            "v2",
				GracefulCloseConnTimeout: 100,
			},
		},
		Security: config.Security{
			RequireBackendTLS: true,
		},
	}
	cfgch <- cfg
	require.Eventually(t, func() bool {
		server.mu.RLock()
		defer server.mu.RUnlock()
		return server.mu.requireBackendTLS == cfg.Security.RequireBackendTLS &&
			server.mu.maxConnections == cfg.Proxy.MaxConnections &&
			server.mu.connBufferSize == cfg.Proxy.ConnBufferSize &&
			server.mu.proxyProtocol == (cfg.Proxy.ProxyProtocol != "") &&
			server.mu.gracefulWait == cfg.Proxy.GracefulWaitBeforeShutdown
	}, 3*time.Second, 10*time.Millisecond)
	server.PreClose()
	require.NoError(t, server.Close())
}

func TestRecoverPanic(t *testing.T) {
	lg, text := logger.CreateLoggerForTest(t)
	certManager := cert.NewCertManager()
	err := certManager.Init(&config.Config{}, lg, nil)
	require.NoError(t, err)
	server, err := NewSQLServer(lg, &config.Config{}, certManager, id.NewIDManager(), nil, &mockHsHandler{
		handshakeResp: func(ctx backend.ConnContext, _ *pnet.HandshakeResp) error {
			if ctx.Value(backend.ConnContextKeyConnID).(uint64) == 1 {
				panic("HandleHandshakeResp panic")
			}
			return nil
		},
	}, nil, nil)
	require.NoError(t, err)
	server.Run(context.Background(), nil)

	_, port, err := net.SplitHostPort(server.listeners[0].Addr().String())
	require.NoError(t, err)
	mdb, err := sql.Open("mysql", fmt.Sprintf("root@tcp(localhost:%s)/test", port))
	require.NoError(t, err)
	// The first connection encounters panic.
	require.ErrorContains(t, mdb.Ping(), "invalid connection")
	require.Eventually(t, func() bool {
		return strings.Contains(text.String(), "panic")
	}, 3*time.Second, 10*time.Millisecond)
	// The second connection gets a server error, which means the server is still running.
	require.ErrorContains(t, mdb.Ping(), "no router")
	require.NoError(t, mdb.Close())
	server.PreClose()
	require.NoError(t, server.Close())
	certManager.Close()
}

type mockHsHandler struct {
	backend.DefaultHandshakeHandler
	handshakeResp func(ctx backend.ConnContext, _ *pnet.HandshakeResp) error
<<<<<<< HEAD
=======
	getRouter     func(ctx backend.ConnContext, _ *pnet.HandshakeResp) (router.Router, error)
	onConnClose   func(backend.ConnContext, backend.ErrorSource) error
>>>>>>> b3fe82de (*: Close connections when memory keeps growing after rejecting connections (#1451))
}

type mockMemUsageProvider struct {
	reject             bool
	toRelease          atomic.Int64
	connBufferMemDelta atomic.Int64
}

func (m *mockMemUsageProvider) RejectConns() (bool, string) {
	if m.reject {
		return true, "high memory usage"
	}
	return false, ""
}

func (m *mockMemUsageProvider) UpdateConnBufferMemory(delta int64) {
	m.connBufferMemDelta.Add(delta)
}

func (m *mockMemUsageProvider) MemoryToRelease() int64 {
	return m.toRelease.Load()
}

type mockMemoryConn struct {
	mem      int64
	inTxn    bool
	graceful bool
	closing  bool
}

func (c *mockMemoryConn) CheckBackend()       {}
func (c *mockMemoryConn) EstimatedMem() int64 { return c.mem }
func (c *mockMemoryConn) InTxn() bool         { return c.inTxn || c.graceful }
func (c *mockMemoryConn) ForceClose() bool {
	if c.closing {
		return false
	}
	c.closing = true
	c.graceful = false
	return true
}

func TestShedConnections(t *testing.T) {
	for _, tc := range []struct {
		name            string
		need            int64
		want            []bool
		wantNext        []bool
		pendingGraceful bool
		alreadyClosing  bool
		allInTxn        bool
	}{
		{name: "disabled", need: 0, want: []bool{false, false, false}, wantNext: []bool{false, false, false}},
		{name: "prefer idle", need: 50, want: []bool{false, true, false}, wantNext: []bool{true, true, false}},
		{name: "select both passes", need: 150, want: []bool{true, true, false}, wantNext: []bool{true, true, true}},
		{name: "not enough connections", need: 400, want: []bool{true, true, true}, wantNext: []bool{true, true, true}},
		{name: "force pending transaction", need: 50, pendingGraceful: true, allInTxn: true, want: []bool{true, false, false}, wantNext: []bool{true, true, false}},
		{name: "skip forced close", need: 150, alreadyClosing: true, want: []bool{true, true, true}, wantNext: []bool{true, true, true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := &mockMemUsageProvider{}
			mem.toRelease.Store(tc.need)
			s := &SQLServer{logger: zap.NewNop(), connMemory: mem}
			clients := []*mockMemoryConn{
				{mem: 100, inTxn: true, graceful: tc.pendingGraceful, closing: tc.alreadyClosing},
				{mem: 100, inTxn: tc.allInTxn},
				{mem: 100, inTxn: true},
			}
			conns := []memoryConn{clients[0], clients[1], clients[2]}
			s.shedConnections(conns)
			for i, cc := range clients {
				require.Equal(t, tc.want[i], cc.closing)
			}
			require.Zero(t, mem.connBufferMemDelta.Load())
			// If memory is still high next tick, continue closing other connections.
			s.shedConnections(conns)
			for i, cc := range clients {
				require.Equal(t, tc.wantNext[i], cc.closing)
			}
		})
	}
}

func (handler *mockHsHandler) OnConnClose(ctx backend.ConnContext, src backend.ErrorSource) error {
	if handler.onConnClose != nil {
		return handler.onConnClose(ctx, src)
	}
	return handler.DefaultHandshakeHandler.OnConnClose(ctx, src)
}

// HandleHandshakeResp only panics for the first connections.
func (handler *mockHsHandler) HandleHandshakeResp(ctx backend.ConnContext, resp *pnet.HandshakeResp) error {
	if handler.handshakeResp != nil {
		return handler.handshakeResp(ctx, resp)
	}
	return nil
}

func (handler *mockHsHandler) GetServerVersion() string {
	return "5.7"
}

// GetRouter returns an error for the second connection.
func (handler *mockHsHandler) GetRouter(backend.ConnContext, *pnet.HandshakeResp) (router.Router, error) {
	return nil, errors.New("no router")
}
