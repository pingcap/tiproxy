//go:build darwin || dragonfly || freebsd || netbsd || openbsd

// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package peeractive

import (
	"context"
	"errors"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.uber.org/zap"
)

// kqueue reports a peer shutdown through EVFILT_READ with EV_EOF. The EOF flag
// is set when the peer has shut down its write side, including when unread
// bytes (such as a TLS alert) are still buffered. Darwin returns the socket
// error, if any, in fflags; zero means an orderly shutdown. The watcher never
// reads the socket and does not call getsockopt(SO_ERROR). EV_CLEAR keeps the
// notification edge-triggered, so pending bytes do not wake the loop again; a
// later FIN still does, because the socket wakeup reactivates the note.
//
// The registration id cannot live in a forged pointer: kqueue user data is a
// pointer on most of these systems and the garbage collector scans it. A real
// heap byte is registered instead, and the id is kept beside that pointer.
// NetBSD stores the same token address in an integer user-data field.
// Flags named here exist on every kqueue target this file builds for.
var eventBits = []eventBit{
	{uint32(syscall.EV_EOF), "EV_EOF"},
	{uint32(syscall.EV_ERROR), "EV_ERROR"},
	{uint32(syscall.EV_ADD), "EV_ADD"},
	{uint32(syscall.EV_DELETE), "EV_DELETE"},
	{uint32(syscall.EV_ENABLE), "EV_ENABLE"},
	{uint32(syscall.EV_DISABLE), "EV_DISABLE"},
	{uint32(syscall.EV_ONESHOT), "EV_ONESHOT"},
	{uint32(syscall.EV_CLEAR), "EV_CLEAR"},
}

type registrationData struct {
	id    uint64
	token *byte // Kept reachable until queued events are drained.
}

// Poller watches peer TCP shutdown for many connections on one kqueue.
// Cancel the context passed to Serve to close it.
type Poller struct {
	mu      sync.Mutex
	regs    map[uint64]*Registration
	byConn  map[uintptr]uint64
	byToken map[uintptr]uint64
	// retired tokens were removed during the current wait. They stay reachable
	// until the next wait returns, so an event already queued can still name them.
	retired []*byte
	stale   []*byte
	nextID  atomic.Uint64
	logger  *zap.Logger
	kq      int
	closed  bool
}

// NewPoller creates a poller. It does not start the wait loop.
// A nil logger discards wait failures.
func NewPoller(logger *zap.Logger) (*Poller, error) {
	kq, err := syscall.Kqueue()
	if err != nil {
		return nil, err
	}
	syscall.CloseOnExec(kq)
	return &Poller{
		kq:      kq,
		logger:  logger,
		regs:    make(map[uint64]*Registration),
		byConn:  make(map[uintptr]uint64),
		byToken: make(map[uintptr]uint64),
	}, nil
}

// Serve reads shutdown events until ctx is cancelled, then closes the poller.
// Events wake the wait immediately; the timeout bounds each wait before checking cancellation.
// A wait error retries. A broken kqueue descriptor is replaced first.
func (p *Poller) Serve(ctx context.Context) {
	if p == nil {
		<-ctx.Done()
		return
	}
	defer p.shutdown()

	events := make([]syscall.Kevent_t, 128)
	for ctx.Err() == nil {
		var n int
		err := p.retryWait(ctx, func() error {
			// Rebuild the timeout each wait. Some kernels write the remaining time back.
			timeout := syscall.NsecToTimespec(int64(200 * time.Millisecond))
			var err error
			n, err = syscall.Kevent(p.kq, nil, events, &timeout)
			return err
		})
		if err != nil {
			return
		}
		for i := range n {
			p.dispatch(&events[i])
		}
		p.mu.Lock()
		previous := p.stale
		p.stale = p.retired
		p.retired = nil
		p.mu.Unlock()
		// previous stays alive through this wait, then becomes collectable.
		runtime.KeepAlive(previous)
	}
}

func (p *Poller) shutdown() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	p.closed = true
	_ = syscall.Close(p.kq)
	// No socket is owned by the poller. Once kqueue is closed it cannot copy
	// another token into events, so all registration roots can be released.
	clear(p.regs)
	clear(p.byConn)
	clear(p.byToken)
	p.retired, p.stale = nil, nil
}

// waitDescriptorLost reports that the kqueue descriptor can no longer be waited on.
// kevent returns EBADF when the number is closed or is not a kqueue. EINVAL is an
// invalid argument, so that descriptor is still ours and must stay open.
func waitDescriptorLost(err error) bool {
	return errors.Is(err, syscall.EBADF)
}

// replaceWaitFD installs a new kqueue. The previous number is left untouched:
// it is already closed, or closing it could hit a reused file. retryWait
// restores watches onto the new descriptor.
func (p *Poller) replaceWaitFD() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return net.ErrClosed
	}
	kq, err := syscall.Kqueue()
	if err != nil {
		return err
	}
	syscall.CloseOnExec(kq)
	p.kq = kq
	return nil
}

func (p *Poller) waitFD() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.kq
}

func (p *Poller) addLocked(r *Registration) (added bool, err error) {
	// Reuse the token across a rebuilt kqueue. The old queue is not read again,
	// so an event already queued there is not delivered.
	if r.token == nil {
		r.token = new(byte)
		p.byToken[tokenKey(r.token)] = r.id
	}
	err = r.control(func(fd int) error {
		var ev syscall.Kevent_t
		syscall.SetKevent(&ev, fd, syscall.EVFILT_READ, syscall.EV_ADD|syscall.EV_CLEAR)
		setKeventID(&ev, r.id, r.token)
		// No event output: registration cannot consume notifications meant for Serve.
		for {
			_, err := syscall.Kevent(p.kq, []syscall.Kevent_t{ev}, nil, nil)
			if errors.Is(err, syscall.EINTR) {
				continue // EV_ADD is idempotent for the same registration.
			}
			added = err == nil
			return err
		}
	})
	return
}

func (p *Poller) deleteLocked(r *Registration) error {
	return r.control(func(fd int) error {
		var ev syscall.Kevent_t
		syscall.SetKevent(&ev, fd, syscall.EVFILT_READ, syscall.EV_DELETE)
		for {
			_, err := syscall.Kevent(p.kq, []syscall.Kevent_t{ev}, nil, nil)
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			if errors.Is(err, syscall.ENOENT) {
				return nil
			}
			return err
		}
	})
}

func (p *Poller) retireLocked(r *Registration) {
	delete(p.regs, r.id)
	if p.byConn[r.key] == r.id {
		delete(p.byConn, r.key)
	}
	delete(p.byToken, tokenKey(r.token))
	p.retired = append(p.retired, r.token)
}

func (p *Poller) dispatch(ev *syscall.Kevent_t) {
	if ev.Flags&syscall.EV_EOF == 0 && ev.Flags&syscall.EV_ERROR == 0 {
		return
	}
	reason := PeerClose{
		Events: uint32(ev.Flags),
		Fflags: ev.Fflags,
	}
	// Copy the errno from the event without consuming SO_ERROR.
	// fflags takes precedence over EV_ERROR's data when both are present.
	if ev.Fflags != 0 {
		reason.Err = syscall.Errno(ev.Fflags)
	} else if ev.Flags&syscall.EV_ERROR != 0 && ev.Data > 0 {
		reason.Err = syscall.Errno(ev.Data)
	}
	p.mu.Lock()
	reg := p.regs[p.eventID(ev)]
	var onClose func(PeerClose)
	if reg != nil {
		onClose = reg.onClose
	}
	p.mu.Unlock()
	if onClose != nil {
		onClose(reason)
	}
}
