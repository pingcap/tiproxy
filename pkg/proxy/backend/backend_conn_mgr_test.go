// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package backend

import (
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/errors"
	"github.com/pingcap/tiproxy/lib/util/logger"
	"github.com/pingcap/tiproxy/lib/util/waitgroup"
	"github.com/pingcap/tiproxy/pkg/balance/router"
	"github.com/pingcap/tiproxy/pkg/metrics"
	pnet "github.com/pingcap/tiproxy/pkg/proxy/net"
	"github.com/pingcap/tiproxy/pkg/proxy/peeractive"
	"github.com/pingcap/tiproxy/pkg/testkit"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

const (
	eventSucceed = iota
	eventFail
	eventClose
)

type event struct {
	from, to  string
	eventName int
}

type mockEventReceiver struct {
	eventCh chan event
}

func newMockEventReceiver() *mockEventReceiver {
	return &mockEventReceiver{
		eventCh: make(chan event, 1),
	}
}

func (mer *mockEventReceiver) OnRedirectSucceed(from, to string, conn router.RedirectableConn) error {
	mer.eventCh <- event{
		from:      from,
		to:        to,
		eventName: eventSucceed,
	}
	return nil
}

func (mer *mockEventReceiver) OnRedirectFail(from, to string, conn router.RedirectableConn) error {
	mer.eventCh <- event{
		from:      from,
		to:        to,
		eventName: eventFail,
	}
	return nil
}

func (mer *mockEventReceiver) OnConnClosed(backendID string, conn router.RedirectableConn) error {
	mer.eventCh <- event{
		from:      backendID,
		eventName: eventClose,
	}
	return nil
}

func (mer *mockEventReceiver) checkEvent(t *testing.T, eventName int) event {
	e := <-mer.eventCh
	require.Equal(t, eventName, e.eventName)
	return e
}

type mockBackendInst struct {
	addr     string
	keyspace string
	cluster  string
	healthy  atomic.Bool
	local    atomic.Bool
}

type countingPacketIO struct {
	pnet.PacketIO
	gracefulCloseCnt atomic.Int32
	closeCnt         atomic.Int32
}

type backendCheckPacketIO struct {
	pnet.PacketIO
	keepaliveCnt atomic.Int32
}

func (io *backendCheckPacketIO) SetKeepalive(config.KeepAlive) error {
	io.keepaliveCnt.Add(1)
	return nil
}

func (cp *countingPacketIO) GracefulClose() error {
	cp.gracefulCloseCnt.Add(1)
	return nil
}

func (cp *countingPacketIO) Close() error {
	cp.closeCnt.Add(1)
	return nil
}

func newMockBackendInst(ts *backendMgrTester) *mockBackendInst {
	mbi := &mockBackendInst{
		addr: ts.tc.backendListener.Addr().String(),
	}
	mbi.setHealthy(true)
	mbi.setLocal(true)
	return mbi
}

func (mbi *mockBackendInst) Addr() string {
	return mbi.addr
}

func (mbi *mockBackendInst) ID() string {
	return mbi.addr
}

func (mbi *mockBackendInst) Healthy() bool {
	return mbi.healthy.Load()
}

func (mbi *mockBackendInst) setHealthy(healthy bool) {
	mbi.healthy.Store(healthy)
}

func (mbi *mockBackendInst) Local() bool {
	return mbi.local.Load()
}

func (mbi *mockBackendInst) setLocal(local bool) {
	mbi.local.Store(local)
}

func (mbi *mockBackendInst) Keyspace() string {
	return mbi.keyspace
}

func (mbi *mockBackendInst) setKeyspace(k string) {
	mbi.keyspace = k
}

func (mbi *mockBackendInst) ClusterName() string {
	return mbi.cluster
}

type runner struct {
	client  func(packetIO pnet.PacketIO) error
	proxy   func(clientIO, backendIO pnet.PacketIO) error
	backend func(packetIO pnet.PacketIO) error
}

// backendMgrTester encapsulates testSuite but is dedicated for BackendConnMgr.
type backendMgrTester struct {
	*testSuite
	t      *testing.T
	lg     *zap.Logger
	closed bool
}

func newBackendMgrTester(t *testing.T, cfg ...cfgOverrider) *backendMgrTester {
	tc := newTCPConnSuite(t)
	cfg = append(cfg, func(cfg *testConfig) {
		cfg.testSuiteConfig.enableRouteLogic = true
	})
	ts, clean := newTestSuite(t, tc, cfg...)
	lg, _ := logger.CreateLoggerForTest(t)
	tester := &backendMgrTester{
		testSuite: ts,
		t:         t,
		lg:        lg,
	}
	t.Cleanup(func() {
		clean()
		if tester.closed {
			return
		}
		err := ts.mp.Close()
		require.NoError(t, err)
		eventReceiver := ts.mp.getEventReceiver()
		if eventReceiver != nil {
			eventReceiver.(*mockEventReceiver).checkEvent(t, eventClose)
		}
	})
	return tester
}

// Define some common runners here to reduce code redundancy.
func (ts *backendMgrTester) firstHandshake4Proxy(clientIO, backendIO pnet.PacketIO) error {
	err := ts.mp.Connect(context.Background(), clientIO, ts.mp.frontendTLSConfig, ts.mp.backendTLSConfig, ts.mp.username, ts.mp.password, ts.mp.dbName)
	require.NoError(ts.t, err)
	mer := newMockEventReceiver()
	ts.mp.SetEventReceiver(mer)
	return nil
}

func (ts *backendMgrTester) handshake4Backend(packetIO pnet.PacketIO) error {
	conn, err := ts.tc.backendListener.Accept()
	require.NoError(ts.t, err)
	ts.tc.backendIO = pnet.NewPacketIO(conn, ts.lg, pnet.DefaultConnBufferSize)
	return ts.mb.authenticate(ts.tc.backendIO)
}

func (ts *backendMgrTester) redirectSucceed4Backend(packetIO pnet.PacketIO) error {
	// respond to `SHOW SESSION STATES`
	ts.mb.respondType = responseTypeResultSet
	err := ts.mb.respond(packetIO)
	require.NoError(ts.t, err)
	err = ts.handshake4Backend(ts.tc.backendIO)
	require.NoError(ts.t, err)
	// respond to `SET SESSION STATES`
	err = ts.respondWithNoTxn4Backend(ts.tc.backendIO)
	require.NoError(ts.t, err)
	// previous connection is closed
	_, err = packetIO.ReadPacket()
	require.True(ts.t, pnet.IsDisconnectError(err))
	return nil
}

func (ts *backendMgrTester) redirectSucceed4Proxy(_, _ pnet.PacketIO) error {
	backend1 := ts.mp.loadBackendIO()
	ts.mp.Redirect(newMockBackendInst(ts))
	ts.mp.getEventReceiver().(*mockEventReceiver).checkEvent(ts.t, eventSucceed)
	require.NotEqual(ts.t, backend1, ts.mp.loadBackendIO())
	require.Equal(ts.t, SrcNone, ts.mp.QuitSource())
	return nil
}

func (ts *backendMgrTester) forwardCmd4Proxy(clientIO, backendIO pnet.PacketIO) error {
	clientIO.ResetSequence()
	firstByte, _, err := clientIO.PeekPacketFirstByte()
	require.NoError(ts.t, err)
	prevCounter, err := readCmdCounter(pnet.Command(firstByte), ts.tc.backendListener.Addr().String())
	require.NoError(ts.t, err)
	_, rsErr := ts.mp.ExecuteCmd(context.Background())
	if pnet.IsMySQLError(rsErr) {
		rsErr = nil
	}
	curCounter, err := readCmdCounter(pnet.Command(firstByte), ts.tc.backendListener.Addr().String())
	require.NoError(ts.t, err)
	require.Equal(ts.t, prevCounter+1, curCounter)
	return rsErr
}

func (ts *backendMgrTester) respondWithNoTxn4Backend(packetIO pnet.PacketIO) error {
	ts.mb.respondType = responseTypeOK
	ts.mb.status = 0
	return ts.mb.respond(packetIO)
}

func (ts *backendMgrTester) startTxn4Backend(packetIO pnet.PacketIO) error {
	ts.mb.respondType = responseTypeOK
	ts.mb.status = pnet.ServerStatusInTrans
	return ts.mb.respond(packetIO)
}

func (ts *backendMgrTester) checkNotRedirected4Proxy(clientIO, backendIO pnet.PacketIO) error {
	redirInfo := ts.mp.redirectInfo.Load()
	require.Nil(ts.t, redirInfo)
	backend1 := ts.mp.loadBackendIO()
	// There is no other way to verify it's not redirected.
	// The buffer size of channel signalReceived is 0, so after the second redirect signal is sent,
	// we can ensure that the first signal is already processed.
	ts.mp.Redirect(newMockBackendInst(ts))
	ts.mp.signalReceived <- signalTypeRedirect
	// The backend connection is still the same.
	require.Equal(ts.t, backend1, ts.mp.loadBackendIO())
	return nil
}

func (ts *backendMgrTester) redirectAfterCmd4Proxy(clientIO, backendIO pnet.PacketIO) error {
	backend1 := ts.mp.loadBackendIO()
	err := ts.forwardCmd4Proxy(clientIO, backendIO)
	require.NoError(ts.t, err)
	ts.mp.getEventReceiver().(*mockEventReceiver).checkEvent(ts.t, eventSucceed)
	require.NotEqual(ts.t, backend1, ts.mp.loadBackendIO())
	return nil
}

func (ts *backendMgrTester) redirectFail4Proxy(clientIO, backendIO pnet.PacketIO) error {
	backend1 := ts.mp.loadBackendIO()
	ts.mp.Redirect(newMockBackendInst(ts))
	ts.mp.getEventReceiver().(*mockEventReceiver).checkEvent(ts.t, eventFail)
	require.Equal(ts.t, backend1, ts.mp.loadBackendIO())
	return nil
}

func (ts *backendMgrTester) checkConnClosed4Proxy(_, _ pnet.PacketIO) error {
	require.Eventually(ts.t, func() bool {
		switch ts.mp.closeStatus.Load() {
		case statusClosing, statusClosed:
			return true
		}
		return false
	}, 3*time.Second, 20*time.Millisecond)
	return nil
}

func (ts *backendMgrTester) runTests(runners []runner) {
	for _, runner := range runners {
		ts.runAndCheck(ts.t, nil, runner.client, runner.backend, runner.proxy)
		require.Equal(ts.t, ts.tc.clientIO.InBytes(), ts.mp.ClientOutBytes())
		require.Equal(ts.t, ts.tc.clientIO.OutBytes(), ts.mp.ClientInBytes())
	}
}

func TestBCCheck(t *testing.T) {
	tests := []struct {
		original *BCConfig
		final    *BCConfig
	}{
		{
			original: &BCConfig{},
			final: &BCConfig{
				DialTimeout:    DialTimeout,
				ConnectTimeout: ConnectTimeout,
			},
		},
		{
			original: &BCConfig{
				DialTimeout:    10 * time.Second,
				ConnectTimeout: 10 * time.Second,
			},
			final: &BCConfig{
				DialTimeout:    10 * time.Second,
				ConnectTimeout: 10 * time.Second,
			},
		},
	}

	for _, test := range tests {
		test.original.check()
		require.Equal(t, *test.final, *test.original)
	}
}

func TestCheckBackend(t *testing.T) {
	backendIO := &backendCheckPacketIO{}
	backendInst := &mockBackendInst{}
	backendInst.setHealthy(true)
	mgr := &BackendConnManager{config: &BCConfig{}}
	mgr.publishBackend(backendIO, backendInst)

	mgr.CheckBackend()
	require.Equal(t, int32(1), backendIO.keepaliveCnt.Load())

	backendInst.setHealthy(false)
	mgr.CheckBackend()
	require.Equal(t, int32(2), backendIO.keepaliveCnt.Load())

	// Keepalive is applied without waiting for a command or migration to release the lock.
	mgr.processLock.Lock()
	mgr.CheckBackend()
	mgr.processLock.Unlock()
	require.Equal(t, int32(3), backendIO.keepaliveCnt.Load())
}

// Test that redirection succeeds immediately if the session is redirect-able.
func TestNormalRedirect(t *testing.T) {
	ts := newBackendMgrTester(t)
	runners := []runner{
		// 1st handshake
		{
			client:  ts.mc.authenticate,
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		// 2nd handshake: redirect immediately after connection
		{
			client:  nil,
			proxy:   ts.redirectSucceed4Proxy,
			backend: ts.redirectSucceed4Backend,
		},
	}
	ts.runTests(runners)
}

// Test redirection when the session has a transaction.
func TestRedirectInTxn(t *testing.T) {
	ts := newBackendMgrTester(t)
	runners := []runner{
		// 1st handshake
		{
			client:  ts.mc.authenticate,
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		// start a transaction to make it unredirect-able
		{
			client:  ts.mc.request,
			proxy:   ts.forwardCmd4Proxy,
			backend: ts.startTxn4Backend,
		},
		// try to redirect but it doesn't redirect
		{
			proxy: ts.checkNotRedirected4Proxy,
		},
		// finish the transaction and it will then automatically redirect
		{
			client: ts.mc.request,
			proxy:  ts.redirectAfterCmd4Proxy,
			backend: func(packetIO pnet.PacketIO) error {
				// respond to the client request
				err := ts.respondWithNoTxn4Backend(packetIO)
				require.NoError(t, err)
				return ts.redirectSucceed4Backend(packetIO)
			},
		},
		// start a transaction to make it unredirect-able
		{
			client:  ts.mc.request,
			proxy:   ts.forwardCmd4Proxy,
			backend: ts.startTxn4Backend,
		},
		// try to redirect but it doesn't redirect
		{
			proxy: ts.checkNotRedirected4Proxy,
		},
		// hold the request and then make it redirect-able
		{
			client: func(packetIO pnet.PacketIO) error {
				ts.mc.sql = "begin"
				return ts.mc.request(packetIO)
			},
			proxy: ts.redirectAfterCmd4Proxy,
			backend: func(packetIO pnet.PacketIO) error {
				// respond to internal COMMIT
				err := ts.respondWithNoTxn4Backend(packetIO)
				require.NoError(t, err)
				// redirect
				err = ts.redirectSucceed4Backend(packetIO)
				require.NoError(t, err)
				// respond to `begin`
				return ts.startTxn4Backend(ts.tc.backendIO)
			},
		},
		// start a transaction to make it unredirect-able
		{
			client:  ts.mc.request,
			proxy:   ts.forwardCmd4Proxy,
			backend: ts.startTxn4Backend,
		},
		// try to redirect but it doesn't redirect
		{
			proxy: ts.checkNotRedirected4Proxy,
		},
		// CHANGE_USER clears the txn
		{
			client: func(packetIO pnet.PacketIO) error {
				ts.mc.cmd = pnet.ComChangeUser
				return ts.mc.request(packetIO)
			},
			proxy: ts.redirectAfterCmd4Proxy,
			backend: func(packetIO pnet.PacketIO) error {
				// respond to the client request
				err := ts.respondWithNoTxn4Backend(packetIO)
				require.NoError(t, err)
				return ts.redirectSucceed4Backend(packetIO)
			},
		},
		// start a transaction to make it unredirect-able
		{
			client: func(packetIO pnet.PacketIO) error {
				ts.mc.cmd = pnet.ComQuery
				return ts.mc.request(packetIO)
			},
			proxy:   ts.forwardCmd4Proxy,
			backend: ts.startTxn4Backend,
		},
		// try to redirect but it doesn't redirect
		{
			proxy: ts.checkNotRedirected4Proxy,
		},
		// internal COMMIT fails and the `begin` is not sent
		{
			client: func(packetIO pnet.PacketIO) error {
				ts.mc.sql = "begin"
				return ts.mc.request(packetIO)
			},
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				return ts.forwardCmd4Proxy(clientIO, backendIO)
			},
			backend: func(packetIO pnet.PacketIO) error {
				// respond to internal COMMIT
				ts.mb.respondType = responseTypeErr
				return ts.mb.respond(packetIO)
			},
		},
		// show session states fails and the `begin` is sent to the old backend
		{
			client: func(packetIO pnet.PacketIO) error {
				ts.mc.sql = "begin"
				return ts.mc.request(packetIO)
			},
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				backend1 := ts.mp.loadBackendIO()
				err := ts.forwardCmd4Proxy(clientIO, backendIO)
				require.NoError(t, err)
				ts.mp.getEventReceiver().(*mockEventReceiver).checkEvent(t, eventFail)
				require.Equal(t, backend1, ts.mp.loadBackendIO())
				require.Equal(t, SrcNone, ts.mp.QuitSource())
				return nil
			},
			backend: func(packetIO pnet.PacketIO) error {
				// respond to internal COMMIT
				err := ts.respondWithNoTxn4Backend(packetIO)
				require.NoError(t, err)
				// respond to `SHOW SESSION_STATES`
				ts.mb.respondType = responseTypeErr
				err = ts.mb.respond(packetIO)
				require.NoError(t, err)
				// respond to `begin`
				return ts.startTxn4Backend(packetIO)
			},
		},
	}

	ts.runTests(runners)
}

type writeNotifyConn struct {
	net.Conn
	writeStarted chan struct{}
	once         sync.Once
}

func (c *writeNotifyConn) Write(p []byte) (int, error) {
	c.once.Do(func() { close(c.writeStarted) })
	return c.Conn.Write(p)
}

func TestClientDisconnectDuringWrite(t *testing.T) {
	mgr := NewBackendConnManager(zap.NewNop(), &DefaultHandshakeHandler{}, nil, 1, &BCConfig{}, nil)
	conn, clientPeer := net.Pipe()
	backendConn, backendPeer := net.Pipe()
	writeStarted := make(chan struct{})
	clientIO := pnet.PacketIO(pnet.NewPacketIO(&writeNotifyConn{Conn: conn, writeStarted: writeStarted}, zap.NewNop(), 0))
	backendIO := pnet.NewPacketIO(backendConn, zap.NewNop(), 0)
	mgr.clientIO.Store(&clientIO)
	mgr.backendSnap.Store(&backendSnap{io: backendIO})
	writeDone := make(chan error, 1)
	var wg waitgroup.WaitGroup
	defer func() {
		// Unblock the writer even when an assertion fails, before releasing its buffers.
		require.NoError(t, clientPeer.Close())
		require.NoError(t, backendPeer.Close())
		wg.Wait()
		require.NoError(t, clientIO.Close())
		require.NoError(t, mgr.Close())
	}()
	wg.Run(func() {
		writeDone <- clientIO.WritePacket(pnet.MakeOKPacket(0, pnet.OKHeader), true)
	})
	select {
	case <-writeStarted:
	case <-time.After(time.Second):
		t.Fatal("client response write did not start")
	}
	// Keep the receive direction open without reading, as with a TCP half-close.
	// net.Pipe makes the blocked response write deterministic.
	require.NoError(t, backendPeer.SetReadDeadline(time.Now().Add(time.Second)))
	mgr.onClientDisconnect(peeractive.PeerClose{})
	require.Equal(t, statusClosing, mgr.closeStatus.Load())
	require.Equal(t, SrcClientNetwork, mgr.QuitSource())
	require.False(t, mgr.ForceClose(), "the disconnect callback must interrupt I/O itself")
	select {
	case err := <-writeDone:
		require.Error(t, err)
	case <-time.After(time.Second):
		t.Fatal("client disconnect did not interrupt the response write")
	}
	var b [1]byte
	_, err := backendPeer.Read(b[:])
	require.ErrorIs(t, err, io.EOF, "client disconnect must still abort the backend")
}

func TestClientDisconnectDuringRedirect(t *testing.T) {
	for _, beforePublish := range []bool{true, false} {
		t.Run(fmt.Sprintf("before_publish=%v", beforePublish), func(t *testing.T) {
			poller := startPeerShutdownWatcher(t)
			ts := newBackendMgrTester(t, func(cfg *testConfig) {
				cfg.proxyConfig.bcConfig.PeerPoller = poller
			})
			ts.runTests([]runner{{
				client:  ts.mc.authenticate,
				proxy:   ts.firstHandshake4Proxy,
				backend: ts.handshake4Backend,
			}})
			ts.mp.SetEventReceiver(nil)

			backendClosed := make(chan struct{})
			if !beforePublish {
				ts.mp.handler.onHandshake = func(_ ConnContext, _ string, err error, _ ErrorSource) {
					require.NoError(t, err)
					require.NoError(t, ts.tc.clientIO.Abort())
					select {
					case <-backendClosed:
					case <-time.After(5 * time.Second):
						t.Error("client disconnect did not close the published backend")
					}
				}
			}
			ts.mp.cmdProcessor.serverStatus = StatusInTrans
			backendInst := router.BackendInst(newMockBackendInst(ts))
			ts.mp.redirectInfo.Store(&backendInst)

			var executeErr error
			var closeStatus int32
			ts.runAndCheck(t, func(t *testing.T, ts *testSuite) {
				require.NoError(t, ts.mc.err)
				require.NoError(t, ts.mb.err)
				require.NoError(t, ts.mp.err)
				require.ErrorIs(t, executeErr, ErrClosing)
				require.Equal(t, statusClosing, closeStatus)
				require.Equal(t, SrcClientNetwork, ts.mp.QuitSource())
			}, func(packetIO pnet.PacketIO) error {
				packetIO.ResetSequence()
				return packetIO.WritePacket(pnet.MakeQueryPacket("begin"), true)
			}, func(packetIO pnet.PacketIO) error {
				// Complete the internal COMMIT and SHOW SESSION_STATES on the old backend.
				require.NoError(t, ts.respondWithNoTxn4Backend(packetIO))
				ts.mb.respondType = responseTypeResultSet
				require.NoError(t, ts.mb.respond(packetIO))
				require.NoError(t, ts.handshake4Backend(packetIO))
				newBackendIO := ts.tc.backendIO
				defer close(backendClosed)
				defer func() { _ = newBackendIO.Close() }()
				if beforePublish {
					// The new socket is not published until its session state is restored.
					newBackendIO.ResetSequence()
					request, err := newBackendIO.ReadPacket()
					require.NoError(t, err)
					require.Equal(t, pnet.ComQuery.Byte(), request[0])
					require.True(t, strings.HasPrefix(string(request[1:]), "SET SESSION_STATES"))
					require.NoError(t, ts.tc.clientIO.Abort())
					_, err = packetIO.ReadPacket()
					require.True(t, pnet.IsDisconnectError(err))
					require.NoError(t, newBackendIO.WritePacket(pnet.MakeOKPacket(0, pnet.OKHeader), true))
				} else {
					require.NoError(t, ts.respondWithNoTxn4Backend(newBackendIO))
				}
				// Only session restoration may reach the new backend, never the held BEGIN.
				newBackendIO.ResetSequence()
				request, err := newBackendIO.ReadPacket()
				require.True(t, pnet.IsDisconnectError(err))
				require.Empty(t, request)
				return nil
			}, func(clientIO, _ pnet.PacketIO) error {
				clientIO.ResetSequence()
				_, executeErr = ts.mp.ExecuteCmd(context.Background())
				closeStatus = ts.mp.closeStatus.Load()
				err := ts.mp.Close()
				ts.closed = true
				return err
			})
		})
	}
}

// Test that the client handshake fails.
func TestConnectFail(t *testing.T) {
	ts := newBackendMgrTester(t)
	runners := []runner{
		{
			client: ts.mc.authenticate,
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				return ts.mp.Connect(context.Background(), clientIO, ts.mp.frontendTLSConfig, ts.mp.backendTLSConfig, "", "", "")
			},
			backend: func(_ pnet.PacketIO) error {
				conn, err := ts.tc.backendListener.Accept()
				require.NoError(ts.t, err)
				ts.tc.backendIO = pnet.NewPacketIO(conn, ts.lg, pnet.DefaultConnBufferSize)
				ts.mb.authSucceed = false
				return ts.mb.authenticate(ts.tc.backendIO)
			},
		},
		{
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				require.Equal(t, SrcClientAuthFail, ts.mp.QuitSource())
				return nil
			},
		},
	}
	ts.runTests(runners)
}

// Test that the proxy works fine when redirection fails.
func TestRedirectFail(t *testing.T) {
	ts := newBackendMgrTester(t)
	runners := []runner{
		// 1st handshake
		{
			client:  ts.mc.authenticate,
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		// show session states fails
		{
			proxy: ts.redirectFail4Proxy,
			backend: func(packetIO pnet.PacketIO) error {
				// respond to `SHOW SESSION_STATES`
				ts.mb.respondType = responseTypeErr
				return ts.mb.respond(packetIO)
			},
		},
		// session token is empty
		{
			proxy: ts.redirectFail4Proxy,
			backend: func(packetIO pnet.PacketIO) error {
				// respond to `SHOW SESSION_STATES`
				ts.mb.respondType = responseTypeResultSet
				ts.mb.sessionToken = ""
				return ts.mb.respond(packetIO)
			},
		},
		// 2nd handshake fails
		{
			proxy: ts.redirectFail4Proxy,
			backend: func(packetIO pnet.PacketIO) error {
				// respond to `SHOW SESSION_STATES`
				ts.mb.sessionToken = mockToken
				err := ts.mb.respondOnce(packetIO)
				require.NoError(t, err)
				conn, err := ts.tc.backendListener.Accept()
				require.NoError(t, err)
				tmpBackendIO := pnet.NewPacketIO(conn, ts.lg, pnet.DefaultConnBufferSize)
				// auth fails
				ts.mb.authSucceed = false
				err = ts.mb.authenticate(tmpBackendIO)
				require.NoError(t, err)
				// the new connection is closed
				_, err = tmpBackendIO.ReadPacket()
				require.True(ts.t, pnet.IsDisconnectError(err))
				return tmpBackendIO.Close()
			},
		},
		// set session states fails
		{
			proxy: ts.redirectFail4Proxy,
			backend: func(packetIO pnet.PacketIO) error {
				// respond to `SHOW SESSION STATES`
				ts.mb.respondType = responseTypeResultSet
				err := ts.mb.respond(packetIO)
				require.NoError(ts.t, err)
				conn, err := ts.tc.backendListener.Accept()
				require.NoError(ts.t, err)
				tmpBackendIO := pnet.NewPacketIO(conn, ts.lg, pnet.DefaultConnBufferSize)
				ts.mb.authSucceed = true
				err = ts.mb.authenticate(tmpBackendIO)
				require.NoError(t, err)
				// respond to `SET SESSION STATES`
				ts.mb.respondType = responseTypeErr
				err = ts.mb.respond(tmpBackendIO)
				require.NoError(t, err)
				// the new connection is closed
				_, err = tmpBackendIO.ReadPacket()
				require.True(ts.t, pnet.IsDisconnectError(err))
				return tmpBackendIO.Close()
			},
		},
	}
	ts.runTests(runners)
}

// Test that the proxy sends the right handshake info after COM_CHANGE_USER and COM_SET_OPTION.
func TestSpecialCmds(t *testing.T) {
	ts := newBackendMgrTester(t)
	runners := []runner{
		// 1st handshake
		{
			client:  ts.mc.authenticate,
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		// change user
		{
			client: func(packetIO pnet.PacketIO) error {
				ts.mc.cmd = pnet.ComChangeUser
				ts.mc.username = "another_user"
				ts.mc.dbName = "another_db"
				return ts.mc.request(packetIO)
			},
			proxy:   ts.forwardCmd4Proxy,
			backend: ts.respondWithNoTxn4Backend,
		},
		// disable multi-stmts
		{
			client: func(packetIO pnet.PacketIO) error {
				ts.mc.cmd = pnet.ComSetOption
				ts.mc.dataBytes = []byte{1, 0}
				return ts.mc.request(packetIO)
			},
			proxy:   ts.forwardCmd4Proxy,
			backend: ts.respondWithNoTxn4Backend,
		},
		// 2nd handshake
		{
			client: nil,
			proxy:  ts.redirectSucceed4Proxy,
			backend: func(packetIO pnet.PacketIO) error {
				ts.mb.sessionStates = "{\"current-db\":\"session_db\"}"
				require.NoError(t, ts.redirectSucceed4Backend(packetIO))
				require.Equal(t, "another_user", ts.mb.username)
				require.Equal(t, "session_db", ts.mb.db)
				expectCap := ts.mp.handshakeHandler.GetCapability() & defaultTestClientCapability &^ (pnet.ClientMultiStatements | pnet.ClientPluginAuthLenencClientData)
				gotCap := ts.mb.capability &^ pnet.ClientPluginAuthLenencClientData
				require.Equal(t, expectCap, gotCap, "expected=%s,got=%s", expectCap, gotCap)
				return nil
			},
		},
	}
	ts.runTests(runners)
}

// Test that ExecuteCmd may return a mysql error, which is required by traffic replay.
func TestReturnMySQLError(t *testing.T) {
	ts := newBackendMgrTester(t)
	tests := []struct {
		runner  runner
		checker checker
	}{
		{
			runner: runner{
				client:  ts.mc.authenticate,
				proxy:   ts.firstHandshake4Proxy,
				backend: ts.handshake4Backend,
			},
		},
		{
			// mysql error
			runner: runner{
				client: func(packetIO pnet.PacketIO) error {
					ts.mc.cmd = pnet.ComQuery
					ts.mc.sql = "select $$"
					return ts.mc.request(packetIO)
				},
				proxy: func(clientIO, backendIO pnet.PacketIO) error {
					clientIO.ResetSequence()
					_, rsErr := ts.mp.ExecuteCmd(context.Background())
					require.True(ts.t, pnet.IsMySQLError(rsErr))
					require.Equal(ts.t, SrcNone, ts.mp.QuitSource())
					return nil
				},
				backend: func(packetIO pnet.PacketIO) error {
					ts.mb.respondType = responseTypeErr
					return ts.mb.respond(packetIO)
				},
			},
		},
		{
			// ErrClosing
			runner: runner{
				client: func(packetIO pnet.PacketIO) error {
					ts.mc.cmd = pnet.ComQuery
					ts.mc.sql = "select $$"
					return ts.mc.request(packetIO)
				},
				proxy: func(clientIO, backendIO pnet.PacketIO) error {
					ts.mp.closeStatus.Store(statusClosing)
					clientIO.ResetSequence()
					_, rsErr := ts.mp.ExecuteCmd(context.Background())
					require.Error(ts.t, rsErr)
					return rsErr
				},
			},
			checker: func(t *testing.T, ts *testSuite) {
				require.True(t, pnet.IsDisconnectError(ts.mc.err))
				require.ErrorIs(t, ts.mp.err, ErrClosing)
			},
		},
	}
	for _, test := range tests {
		ts.runAndCheck(ts.t, test.checker, test.runner.client, test.runner.backend, test.runner.proxy)
	}
}

// Test that closing the BackendConnMgr while it's receiving a redirection signal is OK.
func TestCloseWhileRedirect(t *testing.T) {
	ts := newBackendMgrTester(t)
	runners := []runner{
		// 1st handshake
		{
			client:  ts.mc.authenticate,
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		// close and redirect concurrently
		{
			proxy: func(_, _ pnet.PacketIO) error {
				// Send an event to make Close() block at notifying.
				addr := ts.tc.backendListener.Addr().String()
				eventReceiver := ts.mp.getEventReceiver().(*mockEventReceiver)
				err := eventReceiver.OnRedirectSucceed(addr, addr, ts.mp)
				require.NoError(t, err)
				var wg waitgroup.WaitGroup
				wg.Run(func() {
					_ = ts.mp.Close()
					ts.closed = true
				})
				// Make sure the process goroutine finishes.
				ts.mp.wg.Wait()
				// Redirect() should not panic after Close() and it returns false.
				require.False(t, ts.mp.Redirect(newMockBackendInst(ts)))
				eventReceiver.checkEvent(t, eventSucceed)
				wg.Wait()
				e := eventReceiver.checkEvent(t, eventClose)
				require.Equal(t, addr, e.from)
				require.Equal(t, "", e.to)
				return nil
			},
		},
	}
	ts.runTests(runners)
}

func TestCustomHandshake(t *testing.T) {
	ts := newBackendMgrTester(t, func(cfg *testConfig) {
		handler := cfg.proxyConfig.handler
		handler.handleHandshakeResp = func(ctx ConnContext, resp *pnet.HandshakeResp) error {
			resp.User = "rewritten_user"
			resp.Attrs = map[string]string{"key": "value"}
			return nil
		}
		handler.getCapability = func() pnet.Capability {
			return SupportedServerCapabilities & ^pnet.ClientDeprecateEOF
		}
		handler.getServerVersion = func() string {
			return "test_server_version"
		}
	})
	runners := []runner{
		// 1st handshake
		{
			client: func(packetIO pnet.PacketIO) error {
				if err := ts.mc.authenticate(packetIO); err != nil {
					return err
				}
				require.Equal(t, "test_server_version", ts.mc.serverVersion)
				return nil
			},
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		// query
		{
			client: func(packetIO pnet.PacketIO) error {
				ts.mc.sql = "select 1"
				return ts.mc.request(packetIO)
			},
			proxy: ts.forwardCmd4Proxy,
			backend: func(packetIO pnet.PacketIO) error {
				ts.mb.respondType = responseTypeResultSet
				ts.mb.columns = 1
				ts.mb.rows = 1
				return ts.mb.respond(packetIO)
			},
		},
		// 2nd handshake
		{
			client:  nil,
			proxy:   ts.redirectSucceed4Proxy,
			backend: ts.redirectSucceed4Backend,
		},
		{
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				require.Equal(t, SrcNone, ts.mp.QuitSource())
				return nil
			},
		},
	}
	ts.runTests(runners)
}

func TestGracefulCloseWhenIdle(t *testing.T) {
	ts := newBackendMgrTester(t)
	runners := []runner{
		// 1st handshake
		{
			client:  ts.mc.authenticate,
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		// graceful close
		{
			proxy: func(_, _ pnet.PacketIO) error {
				ts.mp.GracefulClose()
				return nil
			},
		},
		// really closed
		{
			proxy: ts.checkConnClosed4Proxy,
		},
		{
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				require.Equal(t, SrcProxyQuit, ts.mp.QuitSource())
				return nil
			},
		},
	}
	ts.runTests(runners)
}

func TestMemoryCloseState(t *testing.T) {
	mgr := NewBackendConnManager(zap.NewNop(), nil, nil, 1, &BCConfig{}, nil)
	require.Nil(t, mgr.clientIO.Load())
	require.Empty(t, mgr.ClientAddr())
	require.Zero(t, mgr.ClientInBytes())
	require.Zero(t, mgr.ClientOutBytes())
	require.False(t, mgr.InTxn())
	mgr.cmdProcessor.serverStatus = StatusInTrans
	require.True(t, mgr.InTxn())
	mgr.cmdProcessor.serverStatus = 0
	mgr.cmdProcessor.preparedStmtStatus[1] = StatusPrepareWaitFetch
	require.True(t, mgr.InTxn())
	delete(mgr.cmdProcessor.preparedStmtStatus, 1)
	mgr.processLock.Lock()
	require.True(t, mgr.InTxn())
	mgr.processLock.Unlock()
	mgr.readingCmd.Store(true)
	require.True(t, mgr.InTxn())
	mgr.readingCmd.Store(false)
	// Memory pressure can force a connection still waiting for graceful close.
	mgr.GracefulClose()
	require.Equal(t, statusNotifyClose, mgr.closeStatus.Load())
	require.True(t, mgr.ForceClose())
	require.Equal(t, statusClosing, mgr.closeStatus.Load())
	require.False(t, mgr.ForceClose())
}

func TestGracefulCloseWhenActive(t *testing.T) {
	ts := newBackendMgrTester(t)
	runners := []runner{
		// 1st handshake
		{
			client:  ts.mc.authenticate,
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		// start a transaction to make it active
		{
			client:  ts.mc.request,
			proxy:   ts.forwardCmd4Proxy,
			backend: ts.startTxn4Backend,
		},
		// try to gracefully close but it doesn't close
		{
			proxy: func(_, _ pnet.PacketIO) error {
				ts.mp.GracefulClose()
				time.Sleep(300 * time.Millisecond)
				require.Equal(t, statusNotifyClose, ts.mp.closeStatus.Load())
				return nil
			},
		},
		// finish the transaction
		{
			client:  ts.mc.request,
			proxy:   ts.forwardCmd4Proxy,
			backend: ts.respondWithNoTxn4Backend,
		},
		// it will then automatically close
		{
			proxy: ts.checkConnClosed4Proxy,
		},
		{
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				require.Equal(t, SrcProxyQuit, ts.mp.QuitSource())
				return nil
			},
		},
	}
	ts.runTests(runners)
}

// TiDB reports an error for COM_PING during graceful shutdown, so TiProxy does the same.
func TestPingDuringShutdown(t *testing.T) {
	var shuttingDown atomic.Bool
	ts := newBackendMgrTester(t, func(cfg *testConfig) {
		cfg.proxyConfig.bcConfig.ShuttingDown = shuttingDown.Load
		cfg.clientConfig.cmd = pnet.ComPing
	})
	runners := []runner{
		// 1st handshake
		{
			client:  ts.mc.authenticate,
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		// the ping is forwarded to the backend when the proxy is serving
		{
			client:  ts.mc.request,
			proxy:   ts.forwardCmd4Proxy,
			backend: ts.respondWithNoTxn4Backend,
		},
		{
			proxy: func(_, _ pnet.PacketIO) error {
				shuttingDown.Store(true)
				return nil
			},
		},
		// the proxy answers the ping itself with an error and doesn't forward it to the backend
		{
			client: func(packetIO pnet.PacketIO) error {
				packetIO.ResetSequence()
				if err := packetIO.WritePacket([]byte{pnet.ComPing.Byte()}, true); err != nil {
					return err
				}
				pkt, err := packetIO.ReadPacket()
				if err != nil {
					return err
				}
				require.Equal(t, pnet.ErrHeader.Byte(), pkt[0])
				myErr := pnet.ParseErrorPacket(pkt)
				require.Equal(t, uint16(mysql.ER_SERVER_SHUTDOWN), myErr.Code)
				require.Equal(t, "08S01", myErr.State)
				return nil
			},
			proxy: func(_, _ pnet.PacketIO) error {
				backendIO := ts.mp.loadBackendIO()
				backendOutBytes := backendIO.OutBytes()
				ts.mp.loadClientIO().ResetSequence()
				cmd, err := ts.mp.ExecuteCmd(context.Background())
				require.Equal(t, pnet.ComPing, cmd)
				require.True(t, pnet.IsMySQLError(err))
				// The connection is not quitting and nothing is sent to the backend.
				require.Equal(t, SrcNone, ts.mp.QuitSource())
				require.Equal(t, backendOutBytes, backendIO.OutBytes())
				return nil
			},
		},
		// other commands are still forwarded
		{
			client: func(packetIO pnet.PacketIO) error {
				ts.mc.cmd = pnet.ComQuery
				return ts.mc.request(packetIO)
			},
			proxy:   ts.forwardCmd4Proxy,
			backend: ts.respondWithNoTxn4Backend,
		},
	}
	ts.runTests(runners)
}

// Test that the redirection aborted by closing is reported as a failure instead of a success.
// Otherwise, the router moves the connection to the target backend in the connList, which
// leaks the connection in the list.
func TestRedirectAbortedByCloseReportsFail(t *testing.T) {
	ts := newBackendMgrTester(t)
	runners := []runner{
		// 1st handshake
		{
			client:  ts.mc.authenticate,
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		{
			proxy: func(_, _ pnet.PacketIO) error {
				// Simulate the race that the redirect signal is received but the connection
				// starts closing before tryRedirect processes the signal.
				backendInst := router.BackendInst(newMockBackendInst(ts))
				ts.mp.redirectInfo.Store(&backendInst)
				ts.mp.closeStatus.Store(statusNotifyClose)
				ts.mp.processLock.Lock()
				ts.mp.tryRedirect(context.Background())
				ts.mp.processLock.Unlock()
				// The aborted redirection must be reported as a failure, not a success.
				ts.mp.getEventReceiver().(*mockEventReceiver).checkEvent(ts.t, eventFail)
				ts.mp.closeStatus.Store(statusActive)
				return nil
			},
		},
	}
	ts.runTests(runners)
}

func TestGracefulCloseBeforeHandshake(t *testing.T) {
	ts := newBackendMgrTester(t)
	runners := []runner{
		// try to gracefully close before handshake
		{
			proxy: func(_, _ pnet.PacketIO) error {
				ts.mp.GracefulClose()
				return nil
			},
		},
		// connect fails
		{
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				err := ts.mp.Connect(context.Background(), clientIO, ts.mp.frontendTLSConfig, ts.mp.backendTLSConfig, "", "", "")
				require.Error(ts.t, err)
				require.Equal(t, SrcProxyQuit, ts.mp.QuitSource())
				return nil
			},
		},
	}
	ts.runTests(runners)
}

func TestForceClose(t *testing.T) {
	ts := newBackendMgrTester(t)
	requestForwarded := make(chan struct{})
	runners := []runner{
		// 1st handshake
		{
			client:  ts.mc.authenticate,
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		// Force close while ExecuteCmd is waiting for a backend response.
		{
			client: func(packetIO pnet.PacketIO) error {
				packetIO.ResetSequence()
				return packetIO.WritePacket(append([]byte{pnet.ComQuery.Byte()}, []byte("select 1")...), true)
			},
			backend: func(packetIO pnet.PacketIO) error {
				_, err := packetIO.ReadPacket()
				close(requestForwarded)
				return err
			},
			proxy: func(_, _ pnet.PacketIO) error {
				executeDone := make(chan error, 1)
				var wg waitgroup.WaitGroup
				wg.Run(func() {
					_, err := ts.mp.ExecuteCmd(context.Background())
					executeDone <- err
				})
				<-requestForwarded
				require.True(t, ts.mp.ForceClose())
				select {
				case err := <-executeDone:
					require.Error(t, err)
				case <-time.After(time.Second):
					t.Fatal("ExecuteCmd was not interrupted")
				}
				wg.Wait()
				require.True(t, ts.mp.processLock.TryLock())
				ts.mp.processLock.Unlock()
				return nil
			},
		},
		// really closed
		{
			proxy: ts.checkConnClosed4Proxy,
		},
		{
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				require.Equal(t, SrcProxyQuit, ts.mp.QuitSource())
				require.False(t, ts.mp.ForceClose())
				return nil
			},
		},
	}
	ts.runTests(runners)
}

func TestForceCloseUsesGracefulClose(t *testing.T) {
	mgr := NewBackendConnManager(zap.NewNop(), &DefaultHandshakeHandler{}, nil, 1, &BCConfig{}, nil)
	clientIO := &countingPacketIO{}
	backendIO := &countingPacketIO{}
	clientPkt := pnet.PacketIO(clientIO)
	mgr.clientIO.Store(&clientPkt)
	mgr.backendSnap.Store(&backendSnap{io: backendIO})

	require.True(t, mgr.ForceClose())
	require.Equal(t, SrcProxyQuit, mgr.QuitSource())
	require.Equal(t, int32(statusClosing), mgr.closeStatus.Load())
	require.EqualValues(t, 1, clientIO.gracefulCloseCnt.Load())
	require.Zero(t, clientIO.closeCnt.Load())
	require.EqualValues(t, 1, backendIO.gracefulCloseCnt.Load())
	require.Zero(t, backendIO.closeCnt.Load())

	require.False(t, mgr.ForceClose())
	require.EqualValues(t, 1, clientIO.gracefulCloseCnt.Load())
	require.Zero(t, clientIO.closeCnt.Load())
	require.EqualValues(t, 1, backendIO.gracefulCloseCnt.Load())
	require.Zero(t, backendIO.closeCnt.Load())
}

func TestForceCloseInTxn(t *testing.T) {
	ts := newBackendMgrTester(t)
	ts.runTests([]runner{
		{client: ts.mc.authenticate, proxy: ts.firstHandshake4Proxy, backend: ts.handshake4Backend},
		{client: ts.mc.request, proxy: ts.forwardCmd4Proxy, backend: ts.startTxn4Backend},
		{proxy: func(_, _ pnet.PacketIO) error {
			ts.mp.GracefulClose()
			require.Equal(t, statusNotifyClose, ts.mp.closeStatus.Load())
			done := make(chan error, 1)
			var wg waitgroup.WaitGroup
			wg.Run(func() {
				_, err := ts.mp.ExecuteCmd(context.Background())
				done <- err
			})
			require.True(t, ts.mp.ForceClose())
			select {
			case err := <-done:
				require.Error(t, err)
			case <-time.After(time.Second):
				t.Fatal("force close waited for the transaction to finish")
			}
			wg.Wait()
			require.Equal(t, statusClosing, ts.mp.closeStatus.Load())
			require.Equal(t, SrcProxyQuit, ts.mp.QuitSource())
			return nil
		}},
	})
}

func TestForceCloseDuringHandshake(t *testing.T) {
	for i := range 20 {
		mgr := NewBackendConnManager(zap.NewNop(), &CustomHandshakeHandler{}, nil, 1, &BCConfig{}, nil)
		conn, peer := net.Pipe()
		clientIO := pnet.NewPacketIO(conn, zap.NewNop(), 0)
		done := make(chan error, 1)
		var wg waitgroup.WaitGroup
		wg.Run(func() {
			done <- mgr.Connect(context.Background(), clientIO, nil, nil, "", "", "")
		})
		if i%2 == 0 {
			require.Eventually(t, func() bool { return mgr.clientIO.Load() != nil }, time.Second, time.Millisecond)
		}
		require.True(t, mgr.ForceClose())
		select {
		case err := <-done:
			require.Error(t, err)
		case <-time.After(time.Second):
			_ = peer.Close()
			t.Fatal("handshake was not interrupted")
		}
		wg.Wait()
		require.Equal(t, SrcProxyQuit, mgr.QuitSource())
		require.NoError(t, clientIO.Close())
		require.NoError(t, peer.Close())
		require.NoError(t, mgr.Close())
	}
}

func TestForceCloseBackendPublishedLater(t *testing.T) {
	mgr := NewBackendConnManager(zap.NewNop(), nil, nil, 1, &BCConfig{}, nil)
	require.True(t, mgr.ForceClose())
	io := &countingPacketIO{}
	mgr.publishBackend(io, nil)
	require.EqualValues(t, 1, io.gracefulCloseCnt.Load())
	require.Zero(t, io.closeCnt.Load())
}

func TestGetBackendIOForceCloseDuringDial(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce, releaseOnce sync.Once
	releaseDial := func() { releaseOnce.Do(func() { close(release) }) }
	rt := router.NewStaticRouter([]string{"tidb-a.test:4000"})
	handler := &CustomHandshakeHandler{
		getRouter: func(ctx ConnContext, resp *pnet.HandshakeResp) (router.Router, error) {
			return rt, nil
		},
	}
	mgr := NewBackendConnManager(zap.NewNop(), handler, nil, 1, &BCConfig{
		ConnectTimeout: time.Second,
		DialTimeout:    time.Second,
		DialContext: func(ctx context.Context, backendInst router.BackendInst, addr string) (net.Conn, error) {
			enteredOnce.Do(func() { close(entered) })
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			client, peer := net.Pipe()
			_ = peer.Close()
			return client, nil
		},
	}, nil)
	defer func() {
		releaseDial()
		require.NoError(t, mgr.Close())
	}()

	type dialResult struct {
		io  pnet.PacketIO
		err error
	}
	resCh := make(chan dialResult, 1)
	go func() {
		io, err := mgr.getBackendIO(context.Background(), mgr, nil)
		resCh <- dialResult{io: io, err: err}
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("dial did not start")
	}
	require.True(t, mgr.ForceClose())
	releaseDial()
	select {
	case res := <-resCh:
		require.ErrorIs(t, res.err, ErrClosing)
		require.Nil(t, res.io)
	case <-time.After(time.Second):
		t.Fatal("getBackendIO returned the backend dialed after force close")
	}
}

func TestHandlerReturnError(t *testing.T) {
	tests := []struct {
		cfg        cfgOverrider
		errMsg     string
		quitSource ErrorSource
	}{
		{
			cfg: func(config *testConfig) {
				config.proxyConfig.handler.getRouter = func(ctx ConnContext, resp *pnet.HandshakeResp) (router.Router, error) {
					return nil, errors.New("mocked error")
				}
			},
			errMsg:     "mocked error",
			quitSource: SrcProxyErr,
		},
		{
			cfg: func(config *testConfig) {
				config.proxyConfig.handler.handleHandshakeResp = func(ctx ConnContext, resp *pnet.HandshakeResp) error {
					return errors.New("mocked error")
				}
			},
			errMsg:     "mocked error",
			quitSource: SrcProxyErr,
		},
		{
			cfg: func(config *testConfig) {
				config.proxyConfig.bcConfig.ConnectTimeout = time.Second
				config.proxyConfig.handler.getRouter = func(ctx ConnContext, resp *pnet.HandshakeResp) (router.Router, error) {
					return router.NewStaticRouter(nil), nil
				}
			},
			errMsg:     ErrProxyNoBackend.Error(),
			quitSource: SrcProxyNoBackend,
		},
	}
	for _, test := range tests {
		ts := newBackendMgrTester(t, test.cfg)
		rn := runner{
			client: func(packetIO pnet.PacketIO) error {
				err := ts.mc.authenticate(packetIO)
				require.NoError(t, err)
				require.ErrorContains(t, ts.mc.mysqlErr, test.errMsg)
				return nil
			},
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				err := ts.mp.Connect(context.Background(), clientIO, ts.mp.frontendTLSConfig, ts.mp.backendTLSConfig, "", "", "")
				require.Error(t, err)
				require.Equal(t, test.quitSource, ts.mp.QuitSource())
				return nil
			},
			backend: nil,
		}
		ts.runAndCheck(ts.t, func(t *testing.T, ts *testSuite) {}, rn.client, rn.backend, rn.proxy)
	}
}

func TestOnTraffic(t *testing.T) {
	var inBytes, outBytes uint64
	ts := newBackendMgrTester(t, func(config *testConfig) {
		config.proxyConfig.handler.onTraffic = func(cc ConnContext) {
			require.Greater(t, cc.ClientInBytes(), uint64(0))
			require.GreaterOrEqual(t, cc.ClientInBytes(), inBytes)
			inBytes = cc.ClientInBytes()
			require.Greater(t, cc.ClientOutBytes(), uint64(0))
			require.GreaterOrEqual(t, cc.ClientOutBytes(), outBytes)
			outBytes = cc.ClientOutBytes()
		}
	})
	runners := []runner{
		// 1st handshake
		{
			client:  ts.mc.authenticate,
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		// query
		{
			client: func(packetIO pnet.PacketIO) error {
				ts.mc.sql = "select 1"
				return ts.mc.request(packetIO)
			},
			proxy: ts.forwardCmd4Proxy,
			backend: func(packetIO pnet.PacketIO) error {
				ts.mb.respondType = responseTypeResultSet
				ts.mb.columns = 1
				ts.mb.rows = 1
				return ts.mb.respond(packetIO)
			},
		},
	}
	ts.runTests(runners)
}

func TestGetBackendIO(t *testing.T) {
	addrs := make([]string, 0, 3)
	listeners := make([]net.Listener, 0, cap(addrs))

	for i := 0; i < cap(addrs); i++ {
		listener, err := net.Listen("tcp", "0.0.0.0:0")
		require.NoError(t, err)
		listeners = append(listeners, listener)
		addrs = append(addrs, listener.Addr().String())
	}

	rt := router.NewStaticRouter(addrs)
	badAddrs := make(map[string]struct{}, 3)
	handler := &CustomHandshakeHandler{
		getRouter: func(ctx ConnContext, resp *pnet.HandshakeResp) (router.Router, error) {
			return rt, nil
		},
		onHandshake: func(connContext ConnContext, s string, err error, src ErrorSource) {
			if err != nil && len(s) > 0 {
				badAddrs[s] = struct{}{}
			}
			if err != nil {
				require.Equal(t, SrcBackendHandshake, src)
			}
		},
	}
	lg, _ := logger.CreateLoggerForTest(t)
	mgr := NewBackendConnManager(lg, handler, &mockCapture{}, 0, &BCConfig{ConnectTimeout: time.Second}, nil)
	var wg waitgroup.WaitGroup
	for i := 0; i <= len(listeners); i++ {
		acceptedCh := make(chan error, 1)
		wg.Run(func() {
			if i < len(listeners) {
				cn, err := listeners[i].Accept()
				if err == nil {
					err = cn.Close()
				}
				acceptedCh <- err
			}
		})
		io, err := mgr.getBackendIO(context.Background(), mgr, nil)
		if err == nil {
			require.NoError(t, io.Close())
		}
		message := fmt.Sprintf("%d: %s, %+v\n", i, badAddrs, err)
		if i < len(listeners) {
			require.NoError(t, err, message)
			require.NoError(t, <-acceptedCh, message)
			err = listeners[i].Close()
			require.NoError(t, err, message)
		} else {
			require.Error(t, err, message)
		}
		require.True(t, len(badAddrs) <= i, message)
		badAddrs = make(map[string]struct{}, 3)
		wg.Wait()
	}
}

func TestGetBackendIOUsesBackendDialContext(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { require.NoError(t, listener.Close()) }()

	rt := router.NewStaticRouter([]string{"tidb-a.test:4000"})
	handler := &CustomHandshakeHandler{
		getRouter: func(ctx ConnContext, resp *pnet.HandshakeResp) (router.Router, error) {
			return rt, nil
		},
	}
	lg, _ := logger.CreateLoggerForTest(t)
	var gotCluster, gotAddr string
	mgr := NewBackendConnManager(lg, handler, &mockCapture{}, 0, &BCConfig{
		ConnectTimeout: time.Second,
		DialContext: func(ctx context.Context, backendInst router.BackendInst, addr string) (net.Conn, error) {
			gotCluster = backendInst.ClusterName()
			gotAddr = addr
			var dialer net.Dialer
			return dialer.DialContext(ctx, "tcp", listener.Addr().String())
		},
	}, nil)

	acceptedCh := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			err = conn.Close()
		}
		acceptedCh <- err
	}()
	io, err := mgr.getBackendIO(context.Background(), mgr, nil)
	require.NoError(t, err)
	require.NoError(t, io.Close())
	require.NoError(t, <-acceptedCh)
	require.Empty(t, gotCluster)
	require.Equal(t, "tidb-a.test:4000", gotAddr)
}

func startPeerShutdownWatcher(t *testing.T) *peeractive.Poller {
	t.Helper()
	poller, err := peeractive.NewPoller(nil)
	require.NoError(t, err)
	if poller == nil {
		t.Skip("peer shutdown watcher is not available on this platform")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		poller.Serve(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return poller
}

type blockedWatchConn struct {
	net.Conn
	registered chan struct{}
	resume     chan struct{}
	once       sync.Once
}

func (c *blockedWatchConn) SyscallConn() (syscall.RawConn, error) {
	raw, err := c.Conn.(syscall.Conn).SyscallConn()
	return &blockedWatchRawConn{RawConn: raw, conn: c}, err
}

type blockedWatchRawConn struct {
	syscall.RawConn
	conn *blockedWatchConn
}

func (c *blockedWatchRawConn) Control(f func(uintptr)) error {
	err := c.RawConn.Control(f)
	// Pause after ADD releases the original FD. PacketIO.Close must wait for
	// Watch to publish its registration so it can DEL before closing the socket.
	c.conn.once.Do(func() {
		close(c.conn.registered)
		<-c.conn.resume
	})
	return err
}

func TestWatchPacketIOConcurrentClose(t *testing.T) {
	poller := startPeerShutdownWatcher(t)
	for _, abort := range []bool{false, true} {
		t.Run(fmt.Sprintf("abort=%v", abort), func(t *testing.T) {
			closed, readDone := make(chan struct{}), make(chan struct{})
			testkit.TestTCPConn(t, func(t *testing.T, conn net.Conn) {
				blocked := &blockedWatchConn{Conn: conn, registered: make(chan struct{}), resume: make(chan struct{})}
				packetIO := pnet.NewPacketIO(blocked, zap.NewNop(), 0)
				defer func() { require.NoError(t, packetIO.Close()) }()
				var wg waitgroup.WaitGroup
				wg.Run(func() { packetIO.WatchPeerDisconnect(poller, func(peeractive.PeerClose) {}) })
				<-blocked.registered
				closeStarted, closeResult := make(chan struct{}), make(chan error, 1)
				wg.Run(func() {
					close(closeStarted)
					if abort {
						closeResult <- packetIO.Abort()
					} else {
						closeResult <- packetIO.Close()
					}
				})
				<-closeStarted
				var closeErr error
				select {
				case closeErr = <-closeResult:
					close(blocked.resume)
					t.Error("close completed before the pending watch published its registration")
				case <-time.After(100 * time.Millisecond):
					// A synchronized close waits for the pending registration to finish.
					close(blocked.resume)
					closeErr = <-closeResult
				}
				wg.Wait()
				close(closed)
				<-readDone
				require.NoError(t, closeErr)
			}, func(t *testing.T, conn net.Conn) {
				defer close(readDone)
				<-closed
				require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
				var b [1]byte
				_, err := conn.Read(b[:])
				require.ErrorIs(t, err, io.EOF, "a pending watch must not keep a closed socket alive")
			}, 1)
		})
	}
}

type syscallCountConn struct {
	net.Conn
	calls atomic.Int32
}

func (c *syscallCountConn) SyscallConn() (syscall.RawConn, error) {
	c.calls.Add(1)
	return c.Conn.(syscall.Conn).SyscallConn()
}

func TestWatchPacketIOAfterUnwatch(t *testing.T) {
	poller := startPeerShutdownWatcher(t)
	closed, readDone := make(chan struct{}), make(chan struct{})
	signalClosed := sync.OnceFunc(func() { close(closed) })
	testkit.TestTCPConn(t, func(t *testing.T, conn net.Conn) {
		defer signalClosed()
		wrapped := &syscallCountConn{Conn: conn}
		stopped := pnet.NewPacketIO(wrapped, zap.NewNop(), 0)
		stopped.UnwatchPeerDisconnect()
		stopped.WatchPeerDisconnect(poller, func(peeractive.PeerClose) {})
		require.Zero(t, wrapped.calls.Load(), "a stopped PacketIO must not register a watch")

		fresh := pnet.NewPacketIO(wrapped, zap.NewNop(), 0)
		fresh.WatchPeerDisconnect(poller, func(peeractive.PeerClose) {})
		require.NotZero(t, wrapped.calls.Load(), "watch registration calls SyscallConn")
		require.NoError(t, fresh.Close())
		require.NoError(t, stopped.Close())
		signalClosed()
		<-readDone
	}, func(t *testing.T, conn net.Conn) {
		defer close(readDone)
		<-closed
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
		var b [1]byte
		_, err := conn.Read(b[:])
		require.ErrorIs(t, err, io.EOF, "unwatch must prevent registration before the original socket closes")
	}, 1)
}

func TestBackendInactive(t *testing.T) {
	poller := startPeerShutdownWatcher(t)
	ts := newBackendMgrTester(t, func(config *testConfig) {
		config.proxyConfig.bcConfig.PeerPoller = poller
	})
	runners := []runner{
		{
			client:  ts.mc.authenticate,
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		// The backend TCP close is reported by the shutdown watcher.
		{
			proxy: ts.checkConnClosed4Proxy,
			backend: func(packetIO pnet.PacketIO) error {
				return packetIO.Close()
			},
		},
		{
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				require.Equal(t, SrcBackendNetwork, ts.mp.QuitSource())
				return nil
			},
		},
	}
	ts.runTests(runners)
}

func TestBackendDisconnectDuringCommand(t *testing.T) {
	for _, mysqlErr := range []bool{false, true} {
		t.Run(fmt.Sprintf("mysql_error=%v", mysqlErr), func(t *testing.T) {
			ts := newBackendMgrTester(t)
			response := pnet.MakeOKPacket(0, pnet.OKHeader)
			if mysqlErr {
				response = pnet.MakeErrPacket(mysql.NewDefaultError(mysql.ER_UNKNOWN_ERROR))
			}
			ts.runTests([]runner{
				{client: ts.mc.authenticate, proxy: ts.firstHandshake4Proxy, backend: ts.handshake4Backend},
				{
					client: func(packetIO pnet.PacketIO) error {
						packetIO.ResetSequence()
						require.NoError(t, packetIO.WritePacket(pnet.MakeQueryPacket("commit"), true))
						packet, err := packetIO.ReadPacket()
						require.NoError(t, err)
						require.Equal(t, response, packet, "the final response must reach the client before shutdown")
						return nil
					},
					proxy: func(clientIO, _ pnet.PacketIO) error {
						clientIO.ResetSequence()
						_, err := ts.mp.ExecuteCmd(context.Background())
						require.ErrorIs(t, err, ErrClosing)
						require.Equal(t, SrcBackendNetwork, ts.mp.QuitSource())
						require.Equal(t, statusClosing, ts.mp.closeStatus.Load())
						return nil
					},
					backend: func(packetIO pnet.PacketIO) error {
						packetIO.ResetSequence()
						_, err := packetIO.ReadPacket()
						require.NoError(t, err)
						// Force the notification before response forwarding, without relying on FIN timing.
						ts.mp.onBackendDisconnect(ts.mp.loadBackendIO(), peeractive.PeerClose{})
						require.Equal(t, statusActive, ts.mp.closeStatus.Load())
						return packetIO.WritePacket(response, true)
					},
				},
			})
		})
	}
}

func TestBackendDisconnectAfterRedirect(t *testing.T) {
	ts := newBackendMgrTester(t)
	var oldBackendIO pnet.PacketIO
	ts.runTests([]runner{
		{client: ts.mc.authenticate, proxy: ts.firstHandshake4Proxy, backend: ts.handshake4Backend},
		{
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				oldBackendIO = ts.mp.loadBackendIO()
				return ts.redirectSucceed4Proxy(clientIO, backendIO)
			},
			backend: ts.redirectSucceed4Backend,
		},
		{
			client: ts.mc.request,
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				// Unwatch cannot cancel a callback that was already running before migration.
				ts.mp.onBackendDisconnect(oldBackendIO, peeractive.PeerClose{})
				require.Equal(t, SrcNone, ts.mp.QuitSource())
				require.Equal(t, statusActive, ts.mp.closeStatus.Load())
				return ts.forwardCmd4Proxy(clientIO, backendIO)
			},
			backend: ts.respondWithNoTxn4Backend,
		},
	})
}

func TestQuitIgnoresBackendDisconnect(t *testing.T) {
	ts := newBackendMgrTester(t)
	ts.mc.cmd = pnet.ComQuit
	ts.runTests([]runner{
		{client: ts.mc.authenticate, proxy: ts.firstHandshake4Proxy, backend: ts.handshake4Backend},
		{
			client: ts.mc.request,
			proxy: func(clientIO, _ pnet.PacketIO) error {
				clientIO.ResetSequence()
				cmd, err := ts.mp.ExecuteCmd(context.Background())
				require.NoError(t, err)
				require.Equal(t, pnet.ComQuit, cmd)
				// A callback already in progress may arrive after ExecuteCmd returns.
				ts.mp.onBackendDisconnect(ts.mp.loadBackendIO(), peeractive.PeerClose{})
				require.Equal(t, SrcNone, ts.mp.QuitSource())
				require.Equal(t, statusActive, ts.mp.closeStatus.Load())
				return nil
			},
			backend: func(packetIO pnet.PacketIO) error {
				packetIO.ResetSequence()
				packet, err := packetIO.ReadPacket()
				require.NoError(t, err)
				require.Equal(t, []byte{pnet.ComQuit.Byte()}, packet)
				return nil
			},
		},
	})
}

func TestKeepAlive(t *testing.T) {
	ts := newBackendMgrTester(t, func(config *testConfig) {
		config.proxyConfig.bcConfig.HealthyKeepAlive.Idle = time.Minute
		config.proxyConfig.bcConfig.UnhealthyKeepAlive.Idle = time.Second
	})
	runners := []runner{
		{
			client: ts.mc.authenticate,
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				require.NoError(t, ts.firstHandshake4Proxy(clientIO, backendIO))
				require.Equal(t, time.Minute, ts.mp.loadBackendIO().LastKeepAlive().Idle)
				return nil
			},
			backend: ts.handshake4Backend,
		},
		{
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				require.Equal(t, time.Minute, ts.mp.loadBackendIO().LastKeepAlive().Idle)
				ts.mp.backendSnap.Load().backend.(*router.StaticBackend).SetHealthy(false)
				ts.mp.CheckBackend()
				require.Equal(t, time.Second, ts.mp.loadBackendIO().LastKeepAlive().Idle)
				ts.mp.backendSnap.Load().backend.(*router.StaticBackend).SetHealthy(true)
				ts.mp.CheckBackend()
				require.Equal(t, time.Minute, ts.mp.loadBackendIO().LastKeepAlive().Idle)
				return nil
			},
		},
	}
	ts.runTests(runners)
}

func TestConnID(t *testing.T) {
	ids := []uint64{0, 4, 9}
	for _, id := range ids {
		ts := newBackendMgrTester(t, func(config *testConfig) {
			config.proxyConfig.connectionID = id
		})
		runners := []runner{{
			client: func(packetIO pnet.PacketIO) error {
				err := ts.mc.authenticate(packetIO)
				require.Equal(t, ts.mc.connid, id)
				return err
			},
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		}}
		ts.runTests(runners)
	}
}

func TestConnAttrs(t *testing.T) {
	ts := newBackendMgrTester(t)
	attr1 := map[string]string{"k1": "v1"}
	attr2 := map[string]string{"k2": "v2"}
	runners := []runner{
		// 1st handshake
		{
			client: func(packetIO pnet.PacketIO) error {
				ts.mc.attrs = attr1
				return ts.mc.authenticate(packetIO)
			},
			proxy: ts.firstHandshake4Proxy,
			backend: func(packetIO pnet.PacketIO) error {
				err := ts.handshake4Backend(packetIO)
				require.NoError(t, err)
				require.Equal(t, attr1, ts.mb.attrs)
				return nil
			},
		},
		// 2nd handshake
		{
			proxy: ts.redirectSucceed4Proxy,
			backend: func(packetIO pnet.PacketIO) error {
				err := ts.redirectSucceed4Backend(packetIO)
				require.NoError(t, err)
				require.Equal(t, attr1, ts.mb.attrs)
				return nil
			},
		},
		// CHANGE_USER updates attrs
		{
			client: func(packetIO pnet.PacketIO) error {
				ts.mc.cmd = pnet.ComChangeUser
				ts.mc.attrs = attr2
				return ts.mc.request(packetIO)
			},
			proxy: ts.forwardCmd4Proxy,
			backend: func(packetIO pnet.PacketIO) error {
				err := ts.respondWithNoTxn4Backend(packetIO)
				require.NoError(t, err)
				require.Equal(t, attr2, ts.mb.attrs)
				return nil
			},
		},
		// 2nd handshake
		{
			proxy: ts.redirectSucceed4Proxy,
			backend: func(packetIO pnet.PacketIO) error {
				err := ts.redirectSucceed4Backend(packetIO)
				require.NoError(t, err)
				require.Equal(t, attr2, ts.mb.attrs)
				return nil
			},
		},
	}
	ts.runTests(runners)
}

// Test the target backend becomes unhealthy during redirection.
func TestBackendStatusChange(t *testing.T) {
	ts := newBackendMgrTester(t)
	mbi := newMockBackendInst(ts)
	runners := []runner{
		// 1st handshake
		{
			client:  ts.mc.authenticate,
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		// start a transaction to make it unredirect-able
		{
			client:  ts.mc.request,
			proxy:   ts.forwardCmd4Proxy,
			backend: ts.startTxn4Backend,
		},
		// try to redirect but it doesn't redirect
		{
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				ts.mp.Redirect(mbi)
				ts.mp.signalReceived <- signalTypeRedirect
				// the target backend becomes unhealthy now
				mbi.healthy.Store(false)
				return nil
			},
		},
		// finish the transaction and the redirection fails
		{
			client: ts.mc.request,
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				backend1 := ts.mp.loadBackendIO()
				err := ts.forwardCmd4Proxy(clientIO, backendIO)
				require.NoError(ts.t, err)
				ts.mp.getEventReceiver().(*mockEventReceiver).checkEvent(ts.t, eventFail)
				require.Equal(ts.t, backend1, ts.mp.loadBackendIO())
				require.Eventually(ts.t, func() bool {
					return strings.Contains(ts.mp.text.String(), `"redirect_err": "?"`)
				}, time.Second, 10*time.Millisecond)
				require.NotContains(ts.t, ts.mp.text.String(), ErrTargetUnhealthy.Error())
				return nil
			},
			backend: ts.respondWithNoTxn4Backend,
		},
	}

	ts.runTests(runners)
}

func TestCloseWhileConnect(t *testing.T) {
	ts := newBackendMgrTester(t)
	runners := []runner{
		// 1st handshake while force close
		{
			client: ts.mc.authenticate,
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				go func() {
					require.NoError(ts.t, ts.mp.BackendConnManager.Close())
				}()
				err := ts.mp.Connect(context.Background(), clientIO, ts.mp.frontendTLSConfig, ts.mp.backendTLSConfig, "", "", "")
				if err == nil {
					mer := newMockEventReceiver()
					ts.mp.SetEventReceiver(mer)
				}
				return err
			},
			backend: ts.handshake4Backend,
		},
	}

	ts.runTests(runners)
}

// TestChangeUserPacketSizeLimit rejects COM_CHANGE_USER before ReadPacket when the
// first physical fragment exceeds maxAuthPacketSize. The max-fragment case sends
// only the header, so a regression that reads the body blocks until the deadline.
func TestChangeUserPacketSizeLimit(t *testing.T) {
	tests := []struct {
		name   string
		cfg    cfgOverrider
		client func(ts *backendMgrTester, packetIO pnet.PacketIO) error
	}{
		{
			name: "above cap",
			client: func(_ *backendMgrTester, packetIO pnet.PacketIO) error {
				packetIO.ResetSequence()
				data := make([]byte, maxAuthPacketSize+1)
				data[0] = pnet.ComChangeUser.Byte()
				return packetIO.WritePacket(data, true)
			},
		},
		{
			// The header is written on the TCP socket, so this case stays on plaintext.
			name: "max physical fragment",
			cfg: func(cfg *testConfig) {
				cfg.clientConfig.capability &^= pnet.ClientSSL
			},
			client: func(ts *backendMgrTester, packetIO pnet.PacketIO) error {
				if err := packetIO.Flush(); err != nil {
					return err
				}
				hdr := []byte{0xff, 0xff, 0xff, 0x00, pnet.ComChangeUser.Byte()}
				for len(hdr) > 0 {
					n, err := ts.tc.clientConn.Write(hdr)
					if err != nil {
						return err
					}
					hdr = hdr[n:]
				}
				return nil
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var overs []cfgOverrider
			if tt.cfg != nil {
				overs = append(overs, tt.cfg)
			}
			ts := newBackendMgrTester(t, overs...)
			ts.runTests([]runner{{
				client:  ts.mc.authenticate,
				proxy:   ts.firstHandshake4Proxy,
				backend: ts.handshake4Backend,
			}})
			backendIO := ts.mp.loadBackendIO()
			require.NotNil(t, backendIO)
			before := backendIO.OutBytes()
			done := make(chan struct{})
			ts.runAndCheck(t, func(t *testing.T, suite *testSuite) {
				require.ErrorIs(t, suite.mp.err, pnet.ErrPacketTooLarge)
				require.ErrorContains(t, suite.mp.err, "COM_CHANGE_USER")
				require.Equal(t, SrcClientHandshake, Error2Source(suite.mp.err))
				require.Equal(t, SrcClientHandshake, suite.mp.QuitSource())
				require.Equal(t, before, suite.mp.loadBackendIO().OutBytes())
			}, func(packetIO pnet.PacketIO) error {
				return tt.client(ts, packetIO)
			}, func(packetIO pnet.PacketIO) error {
				select {
				case <-done:
					return nil
				case <-time.After(3 * time.Second):
					return packetIO.Close()
				}
			}, func(clientIO, _ pnet.PacketIO) error {
				defer close(done)
				if err := ts.tc.proxyClientConn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
					return err
				}
				clientIO.ResetSequence()
				_, err := ts.mp.ExecuteCmd(context.Background())
				return err
			})
		})
	}
}

// TestExecuteCmdStreamingForwardLargeQuery exercises the path where the first physical
// fragment length is MaxPayloadLen so the proxy forwards COM_QUERY via ForwardPacketTo
// instead of buffering the whole logical packet.
func TestExecuteCmdStreamingForwardLargeQuery(t *testing.T) {
	if testing.Short() {
		t.Skip("allocates a ~32MiB COM_QUERY payload")
	}
	ts := newBackendMgrTester(t)
	clientRunner := func(size int) func(packetIO pnet.PacketIO) error {
		return func(packetIO pnet.PacketIO) error {
			packetIO.ResetSequence()
			data := make([]byte, size)
			data[0] = pnet.ComQuery.Byte()
			if err := packetIO.WritePacket(data, true); err != nil {
				return err
			}
			_, err := packetIO.ReadPacket()
			return err
		}
	}
	runners := []runner{
		{
			client:  ts.mc.authenticate,
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		{
			client:  clientRunner(pnet.MaxPayloadLen),
			proxy:   ts.forwardCmd4Proxy,
			backend: ts.respondWithNoTxn4Backend,
		},
		{
			client:  clientRunner(pnet.MaxPayloadLen + 10),
			proxy:   ts.forwardCmd4Proxy,
			backend: ts.respondWithNoTxn4Backend,
		},
		{
			client:  clientRunner(2 * pnet.MaxPayloadLen),
			proxy:   ts.forwardCmd4Proxy,
			backend: ts.respondWithNoTxn4Backend,
		},
	}
	ts.runTests(runners)
}

func TestCloseWhileExecute(t *testing.T) {
	ts := newBackendMgrTester(t)
	tests := []struct {
		runner  runner
		checker checker
	}{
		{
			// 1st handshake
			runner: runner{
				client:  ts.mc.authenticate,
				proxy:   ts.firstHandshake4Proxy,
				backend: ts.handshake4Backend,
			},
		},
		{
			// execute cmd while force close
			runner: runner{
				client: ts.mc.request,
				proxy: func(clientIO, backendIO pnet.PacketIO) error {
					clientIO.ResetSequence()
					go func() {
						require.NoError(ts.t, ts.mp.BackendConnManager.Close())
					}()
					_, err := ts.mp.ExecuteCmd(context.Background())
					return err
				},
				backend: ts.startTxn4Backend,
			},
			checker: func(t *testing.T, ts *testSuite) {
				if ts.mp.err != nil {
					require.ErrorIs(t, ts.mp.err, ErrClosing)
				}
				if ts.mb.err != nil {
					require.True(t, pnet.IsDisconnectError(ts.mb.err))
				}
			},
		},
	}

	for _, test := range tests {
		ts.runAndCheck(ts.t, test.checker, test.runner.client, test.runner.backend, test.runner.proxy)
	}
}

func TestCloseWhileGracefulClose(t *testing.T) {
	ts := newBackendMgrTester(t)
	runners := []runner{
		// 1st handshake
		{
			client:  ts.mc.authenticate,
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		// graceful close while force close
		{
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				go func() {
					require.NoError(ts.t, ts.mp.BackendConnManager.Close())
				}()
				ts.mp.GracefulClose()
				return nil
			},
		},
	}

	ts.runTests(runners)
}

func TestTrafficMetrics(t *testing.T) {
	meter := newMeter()
	ts := newBackendMgrTester(t, func(cfg *testConfig) {
		cfg.proxyConfig.meter = meter
		cfg.proxyConfig.bcConfig.FromPublicEndpoints = func(net.Addr) bool {
			return true
		}
	})
	var inBytes, inPackets, outBytes, outPackets int
	runners := []runner{
		// 1st handshake
		{
			client:  ts.mc.authenticate,
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		// receive at least 1000 packets
		{
			client: func(packetIO pnet.PacketIO) error {
				ts.mc.sql = "select * from t"
				return ts.mc.request(packetIO)
			},
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				ts.mp.backendSnap.Load().backend.(*router.StaticBackend).SetKeyspace("key1")
				addr := ts.tc.backendListener.Addr().String()
				var err error
				inBytes, inPackets, outBytes, outPackets, err = readTraffic(addr)
				require.NoError(t, err)
				require.True(t, inBytes > 0 && inPackets > 0 && outBytes > 0 && outPackets > 0)
				crossLocationBytes, err := metrics.ReadCounter(metrics.CrossLocationBytesCounter)
				require.NoError(t, err)
				require.NoError(t, ts.forwardCmd4Proxy(clientIO, backendIO))
				inBytes2, inPackets2, outBytes2, outPackets2, err := readTraffic(addr)
				require.NoError(t, err)
				require.True(t, inBytes2 > inBytes && inPackets2 > inPackets && outBytes2 > outBytes && outPackets2 > outPackets)
				require.True(t, inBytes2 > 4096 && inPackets2 > 1000)
				require.True(t, meter.publicRespBytes["key1"] > 4096)
				require.EqualValues(t, 0, meter.privateRespBytes["key1"])
				inBytes, inPackets, outBytes, outPackets = inBytes2, inPackets2, outBytes2, outPackets2
				// The first backend is local, so no cross-az traffic.
				crossLocationBytes2, err := metrics.ReadCounter(metrics.CrossLocationBytesCounter)
				require.NoError(t, err)
				require.True(t, crossLocationBytes2 == crossLocationBytes)
				require.EqualValues(t, 0, meter.crossAZBytes["key1"])
				return nil
			},
			backend: func(packetIO pnet.PacketIO) error {
				ts.mb.respondType = responseTypeResultSet
				ts.mb.columns = 1
				ts.mb.rows = 1000
				return ts.mb.respond(packetIO)
			},
		},
		// 2nd handshake: redirect
		{
			client: nil,
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				backendInst := newMockBackendInst(ts)
				backendInst.setLocal(false)
				backendInst.setKeyspace("key2")
				ts.mp.Redirect(backendInst)
				ts.mp.getEventReceiver().(*mockEventReceiver).checkEvent(ts.t, eventSucceed)
				return nil
			},
			backend: ts.redirectSucceed4Backend,
		},
		// the traffic should still increase after redirection
		{
			client: func(packetIO pnet.PacketIO) error {
				ts.mc.sql = "select 1"
				return ts.mc.request(packetIO)
			},
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				addr := ts.tc.backendListener.Addr().String()
				inBytes1, inPackets1, outBytes1, outPackets1, err := readTraffic(addr)
				require.NoError(t, err)
				require.True(t, inBytes1 > inBytes && inPackets1 > inPackets && outBytes1 > outBytes && outPackets1 > outPackets)
				crossLocationBytes, err := metrics.ReadCounter(metrics.CrossLocationBytesCounter)
				require.NoError(t, err)
				require.NoError(t, ts.forwardCmd4Proxy(clientIO, backendIO))
				inBytes2, inPackets2, outBytes2, outPackets2, err := readTraffic(addr)
				require.NoError(t, err)
				require.True(t, inBytes2 > inBytes1 && inPackets2 > inPackets1 && outBytes2 > outBytes1 && outPackets2 > outPackets1)
				require.True(t, meter.publicRespBytes["key2"] > 0)
				require.EqualValues(t, 0, meter.privateRespBytes["key2"])
				// The second backend is remote, so exists cross-az traffic.
				crossLocationBytes2, err := metrics.ReadCounter(metrics.CrossLocationBytesCounter)
				require.NoError(t, err)
				require.True(t, crossLocationBytes2 > crossLocationBytes)
				require.True(t, meter.crossAZBytes["key2"] > 0)
				return nil
			},
			backend: func(packetIO pnet.PacketIO) error {
				ts.mb.respondType = responseTypeResultSet
				ts.mb.columns = 1
				ts.mb.rows = 1
				return ts.mb.respond(packetIO)
			},
		},
	}
	ts.runTests(runners)
}

func TestDisconnectLog(t *testing.T) {
	ts := newBackendMgrTester(t)
	tests := []struct {
		runner  runner
		checker checker
	}{
		{
			// 1st handshake
			runner: runner{
				client:  ts.mc.authenticate,
				proxy:   ts.firstHandshake4Proxy,
				backend: ts.handshake4Backend,
			},
		},
		{
			// proxy logs SQL when the backend disconnects
			runner: runner{
				client: func(packetIO pnet.PacketIO) error {
					ts.mc.sql = "select 1"
					return ts.mc.request(packetIO)
				},
				proxy: func(clientIO, backendIO pnet.PacketIO) error {
					err := ts.forwardCmd4Proxy(clientIO, backendIO)
					_ = clientIO.Close()
					return err
				},
				backend: func(packetIO pnet.PacketIO) error {
					return packetIO.Close()
				},
			},
			checker: func(t *testing.T, ts *testSuite) {
				require.True(t, pnet.IsDisconnectError(ts.mc.err))
				require.ErrorIs(t, ts.mp.err, ErrBackendConn)
				require.True(t, strings.Contains(ts.mp.text.String(), "select ?"))
			},
		},
	}
	// Do not run ts.runTests(runners) to skip the general checker.
	for _, test := range tests {
		ts.runAndCheck(ts.t, test.checker, test.runner.client, test.runner.backend, test.runner.proxy)
	}
}

func TestProcessSignalsPanic(t *testing.T) {
	ts := newBackendMgrTester(t)
	runners := []runner{
		// 1st handshake
		{
			client:  ts.mc.authenticate,
			proxy:   ts.firstHandshake4Proxy,
			backend: ts.handshake4Backend,
		},
		{
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				// Mock panic in `mgr.processSignals()`.
				ts.mp.handler.onHandshake = func(connContext ConnContext, s string, err error, source ErrorSource) {
					panic("mock panic")
				}
				ts.mp.Redirect(newMockBackendInst(ts))
				// Panic won't set error so it's still treated as success. It's fine because it will close anyway.
				ts.mp.getEventReceiver().(*mockEventReceiver).checkEvent(t, eventSucceed)
				// Do not wait for eventClose because `clean` will wait for it.
				return nil
			},
			backend: ts.redirectSucceed4Backend,
		},
	}
	ts.runTests(runners)
}

func TestCapture(t *testing.T) {
	ts := newBackendMgrTester(t, func(config *testConfig) {
		config.clientConfig.dbName = "test"
		config.proxyConfig.connectionID = 100
		config.proxyConfig.capture = &mockCapture{}
	})
	runners := []runner{
		// 1st handshake
		{
			client: ts.mc.authenticate,
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				now := time.Now()
				err := ts.firstHandshake4Proxy(clientIO, backendIO)
				require.NoError(t, err)
				cpt := ts.mp.cpt.(*mockCapture)
				require.Equal(t, "test", cpt.db)
				require.GreaterOrEqual(t, cpt.startTime, now)
				require.EqualValues(t, 100, cpt.connID)
				return nil
			},
			backend: ts.handshake4Backend,
		},
		{
			client: func(packetIO pnet.PacketIO) error {
				ts.mc.sql = "select 1"
				return ts.mc.request(packetIO)
			},
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				now := time.Now()
				err := ts.forwardCmd4Proxy(clientIO, backendIO)
				cpt := ts.mp.cpt.(*mockCapture)
				packet := append([]byte{pnet.ComQuery.Byte()}, []byte("select 1")...)
				require.Equal(t, packet, cpt.packet)
				require.GreaterOrEqual(t, cpt.startTime, now)
				require.EqualValues(t, 100, cpt.connID)
				require.Contains(t, cpt.initSql, "SET SESSION_STATES")
				return err
			},
			backend: func(packetIO pnet.PacketIO) error {
				// respond to `SHOW SESSION STATES`
				ts.mb.respondType = responseTypeResultSet
				err := ts.mb.respond(packetIO)
				require.NoError(ts.t, err)
				// respond to `select 1`
				ts.mb.respondType = responseTypeResultSet
				ts.mb.columns = 1
				ts.mb.rows = 1
				return ts.mb.respond(packetIO)
			},
		},
		{
			client: func(packetIO pnet.PacketIO) error {
				ts.mc.cmd = pnet.ComStmtPrepare
				ts.mc.sql = "select ?"
				return ts.mc.request(packetIO)
			},
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				now := time.Now()
				err := ts.forwardCmd4Proxy(clientIO, backendIO)
				cpt := ts.mp.cpt.(*mockCapture)
				packet := append([]byte{pnet.ComStmtPrepare.Byte()}, []byte("select ?")...)
				require.Equal(t, packet, cpt.packet)
				require.GreaterOrEqual(t, cpt.startTime, now)
				require.EqualValues(t, 100, cpt.connID)
				require.EqualValues(t, mockCmdInt, cpt.stmtID)
				return err
			},
			backend: func(packetIO pnet.PacketIO) error {
				// respond to COM_STMT_PREPARE
				ts.mb.respondType = responseTypePrepareOK
				ts.mb.params = 1
				ts.mb.columns = 0
				return ts.mb.respond(packetIO)
			},
		},
		{
			proxy: func(clientIO, backendIO pnet.PacketIO) error {
				_ = ts.mp.Close()
				ts.closed = true
				cpt := ts.mp.cpt.(*mockCapture)
				require.Equal(t, []byte{pnet.ComQuit.Byte()}, cpt.packet)
				return nil
			},
		},
	}
	ts.runTests(runners)
}

func TestConnectWithBackend(t *testing.T) {
	ts := newBackendMgrTester(t, func(config *testConfig) {
		config.proxyConfig.username = "u1"
		config.proxyConfig.password = "fake_password"
		config.proxyConfig.dbName = "db1"
	})
	runners := []runner{
		{
			client: nil,
			proxy:  ts.firstHandshake4Proxy,
			backend: func(packetIO pnet.PacketIO) error {
				err := ts.handshake4Backend(packetIO)
				require.Equal(t, "u1", ts.mb.username)
				require.Equal(t, "db1", ts.mb.db)
				return err
			},
		},
	}
	ts.runTests(runners)
}

func BenchmarkSyncMap(b *testing.B) {
	for i := 0; i < b.N; i++ {
		var m sync.Map
		m.Store("1", "1")
		m.Load("1")
	}
}

func BenchmarkLockedMap(b *testing.B) {
	for i := 0; i < b.N; i++ {
		m := make(map[string]string)
		var lock sync.Mutex
		lock.Lock()
		m["1"] = "1"
		_ = m["1"]
		lock.Unlock()
	}
}
