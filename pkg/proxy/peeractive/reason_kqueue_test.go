//go:build darwin || dragonfly || freebsd || netbsd || openbsd

// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package peeractive

import (
	"errors"
	"fmt"
	"strings"
	"syscall"
)

func checkOrderly(c PeerClose) error {
	if c.Err != nil || c.Fflags != 0 {
		return fmt.Errorf("orderly close included an error: %s", c)
	}
	if c.Events&uint32(syscall.EV_EOF) == 0 {
		return fmt.Errorf("orderly close missing EV_EOF: %s", c)
	}
	if !strings.Contains(c.String(), "EV_EOF") {
		return fmt.Errorf("orderly close formatted as %s", c)
	}
	return nil
}

func checkReset(c PeerClose) error {
	if !errors.Is(c.Err, syscall.ECONNRESET) {
		return fmt.Errorf("reset missing ECONNRESET: %s", c)
	}
	if c.Fflags == 0 {
		return fmt.Errorf("reset missing fflags: %s", c)
	}
	if !strings.Contains(c.String(), "connection reset by peer") {
		return fmt.Errorf("reset formatted as %s", c)
	}
	return nil
}
