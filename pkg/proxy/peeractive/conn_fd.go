//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package peeractive

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"syscall"
	"time"

	"github.com/pingcap/tiproxy/lib/util/retry"
	"go.uber.org/zap"
)

// Registration identifies one watch, even after the socket FD has been reused.
// Unwatch it before closing conn. Only conn's owner may close the socket.
type Registration struct {
	registrationData
	poller  *Poller
	conn    net.Conn // Keep the connection identity alive while it is registered.
	raw     syscall.RawConn
	key     uintptr
	onClose func(PeerClose)
}

// Watch registers conn for peer shutdown notifications.
// onClose runs on the Serve goroutine after the poller lock is released,
// so it may unregister a connection. Its argument is the notification the
// platform reported. A nil poller makes this a no-op.
//
// The caller must serialize Watch with Unwatch and closing conn. The poller
// never reads, writes, or closes conn. A new watch replaces an earlier watch
// for the same connection, but an earlier handle cannot cancel the new watch.
func (p *Poller) Watch(conn net.Conn, onClose func(PeerClose)) (*Registration, error) {
	if p == nil || onClose == nil || conn == nil {
		return nil, nil
	}
	key := connKey(conn)
	if key == 0 {
		return nil, fmt.Errorf("peer watch requires a non-nil pointer connection")
	}
	sc, ok := conn.(syscall.Conn)
	if !ok {
		return nil, fmt.Errorf("connection does not expose a socket")
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return nil, fmt.Errorf("get peer watch socket: %w", err)
	}
	if raw == nil {
		return nil, fmt.Errorf("connection returned a nil raw socket")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, net.ErrClosed
	}
	if old := p.regs[p.byConn[key]]; old != nil {
		if err := old.unwatchLocked(); err != nil {
			return nil, err
		}
	}
	r := &Registration{
		registrationData: registrationData{id: p.nextID.Add(1)},
		poller:           p,
		conn:             conn,
		raw:              raw,
		key:              key,
		onClose:          onClose,
	}
	p.regs[r.id] = r
	p.byConn[key] = r.id
	added, err := p.addLocked(r)
	if err != nil {
		r.onClose = nil
		// Control implementations may return an error after invoking the callback.
		// If ADD succeeded, remove its kernel reference before retiring the token.
		if added {
			if cleanupErr := p.deleteLocked(r); cleanupErr != nil {
				return nil, fmt.Errorf("register peer watch: %w", errors.Join(err, cleanupErr))
			}
		}
		p.retireLocked(r)
		return nil, fmt.Errorf("register peer watch: %w", err)
	}
	return r, nil
}

// retryWait repeats wait until it succeeds or ctx is cancelled.
// EINTR is immediate. A broken wait descriptor is replaced before the next try.
// The first failure is logged, and then every 50 failures after that.
func (p *Poller) retryWait(ctx context.Context, wait func() error) error {
	var restorePending bool
	return retry.RetryNotify(func() error {
		if restorePending {
			p.mu.Lock()
			err := p.readdLocked()
			p.mu.Unlock()
			if err != nil {
				return err
			}
			restorePending = false
		}
		err := wait()
		for errors.Is(err, syscall.EINTR) {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			err = wait()
		}
		// EBADF means the number is already gone. Closing it can hit a reused file.
		if errors.Is(err, syscall.EBADF) || errors.Is(err, syscall.EINVAL) {
			if rebuildErr := p.replaceWaitFD(!errors.Is(err, syscall.EBADF)); rebuildErr != nil {
				return rebuildErr
			}
			// A healthy replacement does not make a failed registration succeed.
			// Restore watches before waiting again, retrying on this same descriptor.
			restorePending = true
		}
		return err
	}, ctx, 200*time.Millisecond, retry.InfiniteCnt, func(err error, _ time.Duration) {
		if ctx.Err() != nil || p.logger == nil {
			return
		}
		p.logger.Warn("peer shutdown watcher failed", zap.Error(err))
	}, 50)
}

// readdLocked adds every registration to the current wait descriptor.
// The caller holds p.mu. A closed socket is dropped. Any other failure stays
// registered and is returned so retryWait keeps restoring the watches.
func (p *Poller) readdLocked() error {
	var restoreErr error
	for _, r := range p.regs {
		added, err := p.addLocked(r)
		if err == nil || errors.Is(err, syscall.EEXIST) {
			continue
		}
		if added {
			err = errors.Join(err, p.deleteLocked(r))
		}
		if errors.Is(err, net.ErrClosed) {
			r.onClose = nil
			p.retireLocked(r)
			continue
		}
		restoreErr = errors.Join(restoreErr, fmt.Errorf("restore peer watch %d: %w", r.id, err))
	}
	return restoreErr
}

// Unwatch disables this registration. A callback already in progress may finish.
// It is safe to call repeatedly, including after Serve returns. On a removal
// error the disabled record is retained until a retry succeeds or the poller
// closes, so kqueue cannot return a pointer to a freed token.
func (r *Registration) Unwatch() error {
	if r == nil {
		return nil
	}
	p := r.poller
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.regs[r.id] != r {
		return nil
	}
	return r.unwatchLocked()
}

func (r *Registration) unwatchLocked() error {
	r.onClose = nil
	if err := r.poller.deleteLocked(r); err != nil {
		return fmt.Errorf("remove peer watch: %w", err)
	}
	r.poller.retireLocked(r)
	return nil
}

// control uses only the FD provided during this callback. Never cache it for
// another operation or close it here: net.Conn owns Go's FD lifetime state.
func (r *Registration) control(f func(int) error) error {
	var socketErr error
	err := r.raw.Control(func(fd uintptr) { socketErr = f(int(fd)) })
	return errors.Join(err, socketErr)
}

// connKey identifies the concrete connection while Registration.conn keeps it
// alive. A descriptor number cannot serve as identity because close frees it
// for reuse by another socket.
func connKey(conn net.Conn) uintptr {
	v := reflect.ValueOf(conn)
	if !v.IsValid() || v.Kind() != reflect.Pointer || v.IsNil() {
		return 0
	}
	return v.Pointer()
}
