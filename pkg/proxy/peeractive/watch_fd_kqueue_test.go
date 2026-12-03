//go:build darwin || dragonfly || freebsd || netbsd || openbsd

// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package peeractive

import (
	"context"
	"errors"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestKqueueInvalidArgumentKeepsDescriptor(t *testing.T) {
	p := idlePoller(t)
	oldFD := p.waitFD()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	first := true
	require.NoError(t, p.retryWait(ctx, func() error {
		if first {
			first = false
			return syscall.EINVAL
		}
		return nil
	}))
	require.Equal(t, oldFD, p.waitFD())
}

func assertOriginalWatch(t *testing.T, p *Poller, r *Registration) {
	t.Helper()
	p.mu.Lock()
	err := r.control(func(fd int) error {
		var ev syscall.Kevent_t
		syscall.SetKevent(&ev, fd, syscall.EVFILT_READ, syscall.EV_ENABLE)
		setKeventID(&ev, r.id, r.token)
		// ENABLE without ADD fails if the original descriptor has no knote.
		_, err := syscall.Kevent(p.kq, []syscall.Kevent_t{ev}, nil, nil)
		return err
	})
	p.mu.Unlock()
	require.NoError(t, err, "watch must be installed on the original FD")
}

func nextShutdownEvent(t *testing.T, p *Poller, r *Registration) func() {
	t.Helper()
	var events [8]syscall.Kevent_t
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		timeout := syscall.NsecToTimespec(int64(100 * time.Millisecond))
		n, err := syscall.Kevent(p.kq, nil, events[:], &timeout)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		require.NoError(t, err)
		for _, ev := range events[:n] {
			p.mu.Lock()
			id := p.eventID(&ev)
			p.mu.Unlock()
			if id == r.id && ev.Flags&(syscall.EV_EOF|syscall.EV_ERROR) != 0 {
				return func() { p.dispatch(&ev) }
			}
		}
	}
	t.Fatal("no shutdown event for registration")
	return nil
}
