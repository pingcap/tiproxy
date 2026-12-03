//go:build netbsd

// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package peeractive

import (
	"syscall"
	"unsafe"
)

func setKeventID(ev *syscall.Kevent_t, _ uint64, token *byte) {
	storeKeventToken(&ev.Udata, tokenKey(token))
}

// NetBSD's Udata is int32 or int64 depending on the target architecture.
func storeKeventToken[T ~int32 | ~int64](dst *T, token uintptr) {
	*dst = T(token)
}

func tokenKey(token *byte) uintptr {
	return uintptr(unsafe.Pointer(token))
}

// eventID returns the registration stored for this note. The caller holds p.mu.
func (p *Poller) eventID(ev *syscall.Kevent_t) uint64 {
	return p.byToken[uintptr(ev.Udata)]
}
