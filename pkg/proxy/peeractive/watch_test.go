// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package peeractive

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/tiproxy/lib/util/waitgroup"
)

func TestPeerShutdownWatch(t *testing.T) {
	p, err := NewPoller(nil)
	if err != nil {
		t.Fatal(err)
	}
	if p == nil {
		t.Skip("peer shutdown watcher is not available on this system")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var wg waitgroup.WaitGroup
	wg.Run(func() {
		p.Serve(ctx)
		close(done)
	})
	t.Cleanup(func() {
		cancel()
		<-done
	})

	t.Run("eof after unread data", func(t *testing.T) {
		cli, srv := dialPair(t)
		got := make(chan PeerClose, 1)
		ready := make(chan *Registration, 1)
		reg := watchPeer(t, p, cli, func(reason PeerClose) {
			select {
			case got <- reason:
			default:
			}
			// Production callbacks unregister. This must not deadlock the poller.
			if err := (<-ready).Unwatch(); err != nil {
				t.Error(err)
			}
		})
		ready <- reg
		if _, err := srv.Write([]byte("pending")); err != nil {
			t.Fatal(err)
		}
		// A readable alert must not count as shutdown, and must not stick the loop.
		select {
		case <-got:
			t.Fatal("watcher ran before the peer closed")
		case <-time.After(500 * time.Millisecond):
		}
		if err := srv.Close(); err != nil {
			t.Fatal(err)
		}
		select {
		case reason := <-got:
			if err := checkOrderly(reason); err != nil {
				t.Fatal(err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("watcher did not observe the peer close")
		}
	})

	t.Run("reset carries the platform reason", func(t *testing.T) {
		cli, srv := dialPair(t)
		got := make(chan PeerClose, 1)
		watchPeer(t, p, cli, func(reason PeerClose) {
			select {
			case got <- reason:
			default:
			}
		})
		if err := abortWithRST(srv); err != nil {
			t.Fatal(err)
		}
		select {
		case reason := <-got:
			if err := checkReset(reason); err != nil {
				t.Fatal(err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("watcher did not observe the reset")
		}
	})

	t.Run("already closed with unread data", func(t *testing.T) {
		cli, srv := dialPair(t)
		if _, err := srv.Write([]byte("pending")); err != nil {
			t.Fatal(err)
		}
		if err := srv.Close(); err != nil {
			t.Fatal(err)
		}
		got := make(chan struct{})
		var once sync.Once
		watchPeer(t, p, cli, func(PeerClose) { once.Do(func() { close(got) }) })
		select {
		case <-got:
		case <-time.After(2 * time.Second):
			t.Fatal("watcher did not observe a peer that was already closed")
		}
	})

	t.Run("unwatch ignores a later close", func(t *testing.T) {
		cli, srv := dialPair(t)
		got := make(chan struct{})
		var once sync.Once
		reg := watchPeer(t, p, cli, func(PeerClose) { once.Do(func() { close(got) }) })
		if err := reg.Unwatch(); err != nil {
			t.Fatal(err)
		}
		if err := srv.Close(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-got:
			t.Fatal("watcher ran after unregister")
		case <-time.After(500 * time.Millisecond):
		}
	})

	t.Run("one close does not wake another connection", func(t *testing.T) {
		aCli, aSrv := dialPair(t)
		bCli, bSrv := dialPair(t)
		aGot := make(chan struct{})
		bGot := make(chan struct{})
		var aOnce, bOnce sync.Once
		watchPeer(t, p, aCli, func(PeerClose) { aOnce.Do(func() { close(aGot) }) })
		watchPeer(t, p, bCli, func(PeerClose) { bOnce.Do(func() { close(bGot) }) })
		if err := aSrv.Close(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-aGot:
		case <-time.After(2 * time.Second):
			t.Fatal("watcher did not observe the closed peer")
		}
		select {
		case <-bGot:
			t.Fatal("watcher ran for a connection that is still open")
		case <-time.After(200 * time.Millisecond):
		}
		if err := bSrv.Close(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-bGot:
		case <-time.After(2 * time.Second):
			t.Fatal("watcher did not observe the second peer")
		}
	})

	t.Run("descriptor reuse", func(t *testing.T) {
		for range 50 {
			cli, srv := dialPair(t)
			got := make(chan struct{})
			var once sync.Once
			reg := watchPeer(t, p, cli, func(PeerClose) { once.Do(func() { close(got) }) })
			if err := reg.Unwatch(); err != nil {
				t.Fatal(err)
			}
			if err := cli.Close(); err != nil {
				t.Fatal(err)
			}
			if err := srv.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-got:
				t.Fatal("watcher ran after unregister")
			case <-time.After(20 * time.Millisecond):
			}
		}
		cli, srv := dialPair(t)
		got := make(chan struct{})
		var once sync.Once
		watchPeer(t, p, cli, func(PeerClose) { once.Do(func() { close(got) }) })
		if err := srv.Close(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-got:
		case <-time.After(2 * time.Second):
			t.Fatal("watcher did not observe the peer close after descriptor reuse")
		}
	})
}

func dialPair(t *testing.T) (client, server net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	client, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})
	server, err = ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return client, server
}

func watchPeer(t *testing.T, p *Poller, conn net.Conn, cb func(PeerClose)) *Registration {
	t.Helper()
	r, err := p.Watch(conn, cb)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Unwatch(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Error(err)
		}
	})
	return r
}
