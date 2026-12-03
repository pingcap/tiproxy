//go:build !linux && !darwin && !dragonfly && !freebsd && !netbsd && !openbsd

// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package peeractive

import (
	"errors"
	"net"
)

func abortWithRST(net.Conn) error {
	return errors.New("peer shutdown watcher is not available")
}
