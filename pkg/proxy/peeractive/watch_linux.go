//go:build linux

// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package peeractive

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"syscall"

	"go.uber.org/zap"
)

// peerShutdownEvents is EPOLLRDHUP|EPOLLERR|EPOLLHUP|EPOLLET.
// EPOLLET is the top bit. The syscall constant is negative on some architectures
// and cannot be converted to uint32, so the bit is set directly.
// EPOLLIN is excluded: Linux reports EPOLLRDHUP once the peer has shut down its
// write side, even when a TLS alert is still buffered, so FIN is visible without
// reading protocol bytes. The callback receives this mask. The pending errno is
// left in SO_ERROR so the connection's own read can still observe it.
//
// The registration id is stored in the epoll data word. On arm64 the Go
// EpollEvent has alignment padding before Fd; Fd and Pad are still the two
// halves of that word. A queued event therefore names a registration, not a
// descriptor that the kernel may already have reused.
const peerShutdownEvents = uint32(syscall.EPOLLRDHUP) | uint32(syscall.EPOLLERR) | uint32(syscall.EPOLLHUP) | (uint32(1) << 31)

// epoll stores the registration ID directly; it needs no heap token.
type registrationData struct {
	id uint64
}

var eventBits = []eventBit{
	{uint32(syscall.EPOLLIN), "EPOLLIN"},
	{uint32(syscall.EPOLLPRI), "EPOLLPRI"},
	{uint32(syscall.EPOLLOUT), "EPOLLOUT"},
	{uint32(syscall.EPOLLERR), "EPOLLERR"},
	{uint32(syscall.EPOLLHUP), "EPOLLHUP"},
	{uint32(syscall.EPOLLRDHUP), "EPOLLRDHUP"},
	// EPOLLET is negative on some architectures and cannot be converted to uint32.
	{uint32(1) << 31, "EPOLLET"},
}

// Poller watches peer TCP shutdown for many connections on one epoll set.
// Cancel the context passed to Serve to close it.
type Poller struct {
	mu     sync.Mutex
	regs   map[uint64]*Registration
	byConn map[uintptr]uint64
	nextID atomic.Uint64
	logger *zap.Logger
	epfd   int
	closed bool
}

// NewPoller creates a poller. It does not start the wait loop.
// A nil logger discards wait failures.
func NewPoller(logger *zap.Logger) (*Poller, error) {
	fd, err := syscall.EpollCreate1(syscall.EPOLL_CLOEXEC)
	if err != nil {
		return nil, err
	}
	return &Poller{
		epfd:   fd,
		logger: logger,
		regs:   make(map[uint64]*Registration),
		byConn: make(map[uintptr]uint64),
	}, nil
}

// Serve reads shutdown events until ctx is cancelled, then closes the poller.
// Events wake the wait immediately; the timeout only bounds shutdown.
// A wait error retries. A broken epoll descriptor is replaced first.
func (p *Poller) Serve(ctx context.Context) {
	if p == nil {
		<-ctx.Done()
		return
	}
	defer p.shutdown()

	events := make([]syscall.EpollEvent, 128)
	for ctx.Err() == nil {
		var n int
		err := p.retryWait(ctx, func() error {
			var err error
			n, err = syscall.EpollWait(p.epfd, events, 200)
			return err
		})
		if err != nil {
			return
		}
		for i := range n {
			ev := &events[i]
			id := uint64(uint32(ev.Fd)) | uint64(uint32(ev.Pad))<<32
			p.dispatch(id, ev.Events)
		}
	}
}

func (p *Poller) shutdown() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	p.closed = true
	if p.epfd >= 0 {
		_ = syscall.Close(p.epfd)
		p.epfd = -1
	}
	// Closing our epoll set removes its watches, but leaves Go's sockets alone.
	clear(p.regs)
	clear(p.byConn)
}

func (p *Poller) addLocked(r *Registration) (added bool, err error) {
	ev := syscall.EpollEvent{
		Events: peerShutdownEvents,
		Fd:     int32(uint32(r.id)),
		Pad:    int32(uint32(r.id >> 32)),
	}
	err = r.control(func(fd int) error {
		for {
			err := syscall.EpollCtl(p.epfd, syscall.EPOLL_CTL_ADD, fd, &ev)
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			added = err == nil
			return err
		}
	})
	return
}

// waitDescriptorLost reports that epfd can no longer be waited on.
// epoll_wait returns EBADF when the number is closed, and EINVAL when it is
// open but is not an epoll. The number may already belong to another file.
func waitDescriptorLost(err error) bool {
	return errors.Is(err, syscall.EBADF) || errors.Is(err, syscall.EINVAL)
}

// replaceWaitFD installs a new epoll descriptor. The previous number is left
// untouched: it is already closed, or closing it could hit a reused file.
// retryWait restores watches onto the new descriptor.
func (p *Poller) replaceWaitFD() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return net.ErrClosed
	}
	fd, err := syscall.EpollCreate1(syscall.EPOLL_CLOEXEC)
	if err != nil {
		return err
	}
	p.epfd = fd
	return nil
}

func (p *Poller) waitFD() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.epfd
}

func (p *Poller) deleteLocked(r *Registration) error {
	return r.control(func(fd int) error {
		for {
			err := syscall.EpollCtl(p.epfd, syscall.EPOLL_CTL_DEL, fd, nil)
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
}

func (p *Poller) dispatch(id uint64, events uint32) {
	p.mu.Lock()
	reg := p.regs[id]
	var onClose func(PeerClose)
	if reg != nil {
		onClose = reg.onClose
	}
	p.mu.Unlock()
	if onClose != nil {
		onClose(PeerClose{Events: events})
	}
}
