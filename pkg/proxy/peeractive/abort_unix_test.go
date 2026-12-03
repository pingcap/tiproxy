//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package peeractive

import (
	"errors"
	"net"
	"syscall"
)

func abortWithRST(conn net.Conn) error {
	sc, ok := conn.(syscall.Conn)
	if !ok {
		return errors.New("connection does not expose a socket")
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return err
	}
	var sockErr error
	if err = raw.Control(func(fd uintptr) {
		linger := syscall.Linger{Onoff: 1, Linger: 0}
		sockErr = syscall.SetsockoptLinger(int(fd), syscall.SOL_SOCKET, syscall.SO_LINGER, &linger)
	}); err != nil {
		return err
	}
	if sockErr != nil {
		return sockErr
	}
	return conn.Close()
}
