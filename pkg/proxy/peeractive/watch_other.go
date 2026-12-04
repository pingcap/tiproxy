//go:build !linux && !darwin && !dragonfly && !freebsd && !netbsd && !openbsd

// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package peeractive

import (
	"context"
	"net"

	"go.uber.org/zap"
)

var eventBits []eventBit

// Poller is unused on systems without epoll or kqueue.
// NewPoller returns nil so callers leave peer shutdown watching disabled.
type Poller struct{}

// Registration is unused on systems without a peer shutdown watcher.
type Registration struct{}

// NewPoller reports that this system has no peer shutdown watcher.
func NewPoller(*zap.Logger) (*Poller, error) { return nil, nil }

// Serve blocks until ctx is cancelled.
func (p *Poller) Serve(ctx context.Context) {
	<-ctx.Done()
}

// Watch registers conn for peer shutdown notifications.
func (p *Poller) Watch(net.Conn, func(PeerClose)) (*Registration, error) { return nil, nil }

// Unwatch does nothing on systems without a peer shutdown watcher.
func (r *Registration) Unwatch() error { return nil }
