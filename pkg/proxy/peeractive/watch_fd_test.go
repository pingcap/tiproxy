//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package peeractive

import (
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/pingcap/tiproxy/lib/util/waitgroup"
	"github.com/stretchr/testify/require"
)

func idlePoller(t *testing.T) *Poller {
	t.Helper()
	p, err := NewPoller(nil)
	require.NoError(t, err)
	t.Cleanup(p.shutdown)
	// Exercise both halves of epoll's user data word.
	p.nextID.Store(1 << 32)
	return p
}

func pairListener(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	return ln
}

func pairFromListener(t *testing.T, ln net.Listener) (net.Conn, net.Conn) {
	t.Helper()
	client, err := net.DialTimeout("tcp", ln.Addr().String(), time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	server, err := ln.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Close() })
	return client, server
}

func TestPollerRebuildsAfterWaitError(t *testing.T) {
	p, err := NewPoller(nil)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var wg waitgroup.WaitGroup
	wg.Run(func() {
		p.Serve(ctx)
		close(done)
	})
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("poller Serve did not return")
		}
	})

	ln := pairListener(t)
	cli, srv := pairFromListener(t, ln)
	got := make(chan struct{}, 1)
	reg, err := p.Watch(cli, func(PeerClose) {
		select {
		case got <- struct{}{}:
		default:
		}
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = reg.Unwatch() })

	// Serve is blocked on this descriptor. Closing it fails the wait.
	// The peer is closed after the replacement is installed, so the restored
	// registration has to observe a new shutdown.
	time.Sleep(50 * time.Millisecond)
	require.NoError(t, syscall.Close(p.waitFD()))
	time.Sleep(500 * time.Millisecond)
	require.NoError(t, srv.Close())
	select {
	case <-got:
	case <-time.After(3 * time.Second):
		t.Fatal("existing watch was not restored after the poller descriptor failed")
	}

	cli2, srv2 := pairFromListener(t, ln)
	got2 := make(chan struct{}, 1)
	reg2, err := p.Watch(cli2, func(PeerClose) {
		select {
		case got2 <- struct{}{}:
		default:
		}
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = reg2.Unwatch() })
	require.NoError(t, srv2.Close())
	select {
	case <-got2:
	case <-time.After(2 * time.Second):
		t.Fatal("watch registered after rebuild did not observe the peer close")
	}
}

func TestPollerRebuildRetriesRegistration(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode int32
	}{
		{name: "before ADD", mode: 3},
		{name: "after ADD", mode: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := idlePoller(t)
			client, peer := dialPair(t)
			conn := &failingControlConn{Conn: client}
			got := make(chan struct{}, 1)
			reg := watchPeer(t, p, conn, func(PeerClose) {
				select {
				case got <- struct{}{}:
				default:
				}
			})
			t.Cleanup(func() { _ = reg.Unwatch() })
			conn.mode.Store(tc.mode)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			oldFD := p.waitFD()
			firstWait := true
			require.NoError(t, p.retryWait(ctx, func() error {
				if firstWait {
					firstWait = false
					// Inject a lost descriptor without closing the live number.
					// Closing it here can race with reuse; EBADF abandons it.
					return syscall.EBADF
				}
				return nil
			}))
			require.NotEqual(t, oldFD, p.waitFD())
			require.NoError(t, syscall.Close(oldFD))
			require.Zero(t, conn.mode.Load(), "the transient registration failure was exercised")

			var wg waitgroup.WaitGroup
			wg.Run(func() { p.Serve(ctx) })
			t.Cleanup(func() { cancel(); wg.Wait() })
			require.NoError(t, peer.Close())
			select {
			case <-got:
			case <-time.After(2 * time.Second):
				t.Fatal("watch was not restored after the transient registration failure")
			}
			// MOD/ENABLE rewrites the installed watch. Check it only after the
			// restored registration has already delivered this close.
			assertOriginalWatch(t, p, reg)
		})
	}
}

// socketFD is only used to assert actual reuse in tests. Production code must
// never retain a numeric socket FD beyond RawConn.Control.
func socketFD(t *testing.T, conn net.Conn) int {
	t.Helper()
	raw, err := conn.(syscall.Conn).SyscallConn()
	require.NoError(t, err)
	var fd int
	require.NoError(t, raw.Control(func(value uintptr) { fd = int(value) }))
	return fd
}

func checkPayload(t *testing.T, client, server net.Conn, payload string) {
	t.Helper()
	require.NoError(t, client.SetReadDeadline(time.Now().Add(time.Second)))
	require.NoError(t, server.SetWriteDeadline(time.Now().Add(time.Second)))
	_, err := server.Write([]byte(payload))
	require.NoError(t, err)
	data := make([]byte, len(payload))
	_, err = io.ReadFull(client, data)
	require.NoError(t, err)
	require.Equal(t, payload, string(data))
}

func TestWatchOriginalFDReuseAndStaleEvent(t *testing.T) {
	for _, closeFirst := range []bool{false, true} {
		name := "unwatch before close"
		if closeFirst {
			name = "close before unwatch"
		}
		t.Run(name, func(t *testing.T) {
			p := idlePoller(t)
			ln := pairListener(t)
			old, peer := pairFromListener(t, ln)
			fd := socketFD(t, old)
			var oldCalls, newCalls int
			oldReg := watchPeer(t, p, old, func(PeerClose) { oldCalls++ })
			assertOriginalWatch(t, p, oldReg)
			require.NoError(t, peer.Close())
			// Hold a real event already copied out of the kernel, as Serve may do
			// concurrently with removal. Unwatch cannot retract this copy.
			stale := nextShutdownEvent(t, p, oldReg)
			if !closeFirst {
				require.NoError(t, oldReg.Unwatch())
			}
			require.NoError(t, old.Close())
			fresh, freshPeer := pairFromListener(t, ln)
			require.Equal(t, fd, socketFD(t, fresh), "test must reuse the original socket FD")
			freshReg := watchPeer(t, p, fresh, func(PeerClose) { newCalls++ })
			if closeFirst {
				// Control on the old Go connection must reject deletion, rather
				// than EV_DELETE/EPOLL_CTL_DEL the reused numeric descriptor.
				require.ErrorIs(t, oldReg.Unwatch(), net.ErrClosed)
			} else {
				require.NoError(t, oldReg.Unwatch())
			}
			stale()
			runtime.GC()
			stale()
			require.Zero(t, oldCalls)
			require.Zero(t, newCalls)
			// An old net.Conn must retain Go's closed state. Only the new
			// connection is allowed to read the new peer's unique payload.
			_, err := freshPeer.Write([]byte("new connection only"))
			require.NoError(t, err)
			var data [19]byte
			_, err = old.Read(data[:])
			require.ErrorIs(t, err, net.ErrClosed)
			require.NoError(t, fresh.SetReadDeadline(time.Now().Add(time.Second)))
			_, err = io.ReadFull(fresh, data[:])
			require.NoError(t, err)
			require.Equal(t, "new connection only", string(data[:]))
			assertOriginalWatch(t, p, freshReg)
			require.NoError(t, freshPeer.Close())
			nextShutdownEvent(t, p, freshReg)()
			require.Zero(t, oldCalls)
			require.Equal(t, 1, newCalls)
		})
	}
}

func TestOldRegistrationCannotCancelReplacement(t *testing.T) {
	p := idlePoller(t)
	client, peer := dialPair(t)
	var oldCalls, newCalls int
	old := watchPeer(t, p, client, func(PeerClose) { oldCalls++ })
	fresh := watchPeer(t, p, client, func(PeerClose) { newCalls++ })
	require.NoError(t, old.Unwatch())
	assertOriginalWatch(t, p, fresh)
	checkPayload(t, client, peer, "still open after replacing the watch")
	require.NoError(t, peer.Close())
	nextShutdownEvent(t, p, fresh)()
	require.Zero(t, oldCalls)
	require.Equal(t, 1, newCalls)
}

func TestCallbackInProgressAfterFDReuse(t *testing.T) {
	p := idlePoller(t)
	ln := pairListener(t)
	old, peer := pairFromListener(t, ln)
	fd := socketFD(t, old)
	entered, resume := make(chan struct{}), make(chan struct{})
	result := make(chan error, 1)
	var once sync.Once
	release := func() { once.Do(func() { close(resume) }) }
	ctx, cancel := context.WithCancel(context.Background())
	var wg waitgroup.WaitGroup
	wg.Run(func() { p.Serve(ctx) })
	t.Cleanup(func() { release(); cancel(); wg.Wait() })
	oldReg := watchPeer(t, p, old, func(PeerClose) {
		close(entered)
		<-resume
		var b [1]byte
		_, err := old.Read(b[:])
		result <- err
	})
	require.NoError(t, peer.Close())
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("callback did not start")
	}
	// Unwatch must finish without waiting for a callback that may itself close
	// the connection. The callback must only reference the old Go connection.
	require.NoError(t, oldReg.Unwatch())
	require.NoError(t, old.Close())
	fresh, freshPeer := pairFromListener(t, ln)
	require.Equal(t, fd, socketFD(t, fresh))
	got := make(chan struct{}, 1)
	watchPeer(t, p, fresh, func(PeerClose) { got <- struct{}{} })
	_, err := freshPeer.Write([]byte("fresh"))
	require.NoError(t, err)
	release()
	select {
	case err := <-result:
		require.ErrorIs(t, err, net.ErrClosed)
	case <-time.After(2 * time.Second):
		t.Fatal("old callback did not finish")
	}
	require.NoError(t, fresh.SetReadDeadline(time.Now().Add(time.Second)))
	var data [5]byte
	_, err = io.ReadFull(fresh, data[:])
	require.NoError(t, err)
	require.Equal(t, "fresh", string(data[:]))
	require.NoError(t, freshPeer.Close())
	select {
	case <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("old callback affected the new watch")
	}
}

type failingControlConn struct {
	net.Conn
	mode atomic.Int32 // 1/2: fail before/after callback; 3/4: fail once before/after callback.
}

func (c *failingControlConn) SyscallConn() (syscall.RawConn, error) {
	raw, err := c.Conn.(syscall.Conn).SyscallConn()
	return &failingControlRawConn{RawConn: raw, conn: c}, err
}

type failingControlRawConn struct {
	syscall.RawConn
	conn *failingControlConn
}

func (r *failingControlRawConn) Control(f func(uintptr)) error {
	mode := r.conn.mode.Load()
	if mode == 3 || mode == 4 {
		r.conn.mode.Store(0)
	}
	if mode == 1 {
		return syscall.EINVAL
	}
	if mode == 3 {
		return syscall.ENOMEM
	}
	err := r.RawConn.Control(f)
	if mode == 2 {
		return errors.Join(err, syscall.EINVAL)
	}
	if mode == 4 {
		return errors.Join(err, syscall.ENOMEM)
	}
	return err
}

func TestWatchFailureDoesNotCloseSocket(t *testing.T) {
	for _, mode := range []int32{1, 2} {
		t.Run(map[int32]string{1: "before ADD", 2: "after ADD"}[mode], func(t *testing.T) {
			p := idlePoller(t)
			client, peer := dialPair(t)
			conn := &failingControlConn{Conn: client}
			conn.mode.Store(mode)
			_, err := p.Watch(conn, func(PeerClose) { t.Error("failed watch dispatched") })
			require.ErrorIs(t, err, syscall.EINVAL)
			checkPayload(t, client, peer, "open after failed registration")
			conn.mode.Store(0)
			reg := watchPeer(t, p, conn, func(PeerClose) {})
			assertOriginalWatch(t, p, reg)
			require.NoError(t, reg.Unwatch())
			checkPayload(t, client, peer, "open after unregistering")
		})
	}
}

func TestFailedUnwatchRetainsRegistration(t *testing.T) {
	p := idlePoller(t)
	client, peer := dialPair(t)
	conn := &failingControlConn{Conn: client}
	calls := 0
	reg := watchPeer(t, p, conn, func(PeerClose) { calls++ })
	conn.mode.Store(1)
	require.ErrorIs(t, reg.Unwatch(), syscall.EINVAL)
	p.mu.Lock()
	retained := p.regs[reg.id] == reg && reg.onClose == nil
	p.mu.Unlock()
	require.True(t, retained, "failed DEL must disable the callback and retain its token")
	checkPayload(t, client, peer, "failed removal leaves the socket open")
	require.NoError(t, peer.Close())
	stale := nextShutdownEvent(t, p, reg)
	runtime.GC()
	stale()
	require.Zero(t, calls)
	conn.mode.Store(0)
	require.NoError(t, reg.Unwatch())
	stale()
	require.Zero(t, calls)
	p.mu.Lock()
	_, retained = p.regs[reg.id]
	p.mu.Unlock()
	require.False(t, retained)
}

func TestPollerShutdownDoesNotCloseSockets(t *testing.T) {
	p := idlePoller(t)
	client, peer := dialPair(t)
	reg := watchPeer(t, p, client, func(PeerClose) { t.Error("closed poller dispatched") })
	ctx, cancel := context.WithCancel(context.Background())
	var wg waitgroup.WaitGroup
	wg.Run(func() { p.Serve(ctx) })
	cancel()
	wg.Wait()
	require.NoError(t, reg.Unwatch())
	checkPayload(t, client, peer, "poller shutdown preserves the Go socket")
	_, err := p.Watch(client, func(PeerClose) {})
	require.ErrorIs(t, err, net.ErrClosed)
	checkPayload(t, client, peer, "closed poller cannot close the Go socket")
}
