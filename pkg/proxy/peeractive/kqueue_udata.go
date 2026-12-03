//go:build darwin || dragonfly || freebsd || openbsd

// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package peeractive

import (
	"syscall"
	"unsafe"
)

func setKeventID(ev *syscall.Kevent_t, _ uint64, token *byte) {
	ev.Udata = token
}

func tokenKey(token *byte) uintptr {
	return uintptr(unsafe.Pointer(token))
}

// eventID returns the registration stored for this note. The caller holds p.mu.
func (p *Poller) eventID(ev *syscall.Kevent_t) uint64 {
	if ev.Udata == nil {
		return 0
	}
	return p.byToken[tokenKey(ev.Udata)]
}
