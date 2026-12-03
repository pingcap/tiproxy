//go:build linux

// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package peeractive

import (
	"fmt"
	"strings"
	"syscall"
)

func checkOrderly(c PeerClose) error {
	if c.Err != nil || c.Fflags != 0 {
		return fmt.Errorf("orderly close included an error: %s", c)
	}
	if c.Events&uint32(syscall.EPOLLRDHUP) == 0 {
		return fmt.Errorf("orderly close missing EPOLLRDHUP: %s", c)
	}
	if c.Events&uint32(syscall.EPOLLERR) != 0 {
		return fmt.Errorf("orderly close reported EPOLLERR: %s", c)
	}
	if !strings.Contains(c.String(), "EPOLLRDHUP") {
		return fmt.Errorf("orderly close formatted as %s", c)
	}
	return nil
}

func checkReset(c PeerClose) error {
	if c.Err != nil || c.Fflags != 0 {
		return fmt.Errorf("reset must leave SO_ERROR unread: %s", c)
	}
	if c.Events&uint32(syscall.EPOLLERR) == 0 {
		return fmt.Errorf("reset missing EPOLLERR: %s", c)
	}
	if !strings.Contains(c.String(), "EPOLLERR") {
		return fmt.Errorf("reset formatted as %s", c)
	}
	return nil
}
