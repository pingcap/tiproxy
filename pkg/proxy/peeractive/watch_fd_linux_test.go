//go:build linux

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

func TestEpollInvalidArgumentReplacesWithoutClosing(t *testing.T) {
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
	require.NotEqual(t, oldFD, p.waitFD())
	require.NoError(t, syscall.Close(oldFD))
}

func assertOriginalWatch(t *testing.T, p *Poller, r *Registration) {
	t.Helper()
	p.mu.Lock()
	err := r.control(func(fd int) error {
		ev := syscall.EpollEvent{Events: peerShutdownEvents, Fd: int32(uint32(r.id)), Pad: int32(uint32(r.id >> 32))}
		// MOD requires the exact descriptor used for ADD. A duplicate FD's
		// registration does not make this succeed on the original descriptor.
		return syscall.EpollCtl(p.epfd, syscall.EPOLL_CTL_MOD, fd, &ev)
	})
	p.mu.Unlock()
	require.NoError(t, err, "watch must be installed on the original FD")
}

func nextShutdownEvent(t *testing.T, p *Poller, r *Registration) func() {
	t.Helper()
	var events [8]syscall.EpollEvent
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		n, err := syscall.EpollWait(p.epfd, events[:], 100)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		require.NoError(t, err)
		for _, ev := range events[:n] {
			id := uint64(uint32(ev.Fd)) | uint64(uint32(ev.Pad))<<32
			if id == r.id {
				return func() { p.dispatch(id, ev.Events) }
			}
		}
	}
	t.Fatal("no shutdown event for registration")
	return nil
}
