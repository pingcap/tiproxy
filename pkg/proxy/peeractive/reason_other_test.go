//go:build !linux && !darwin && !dragonfly && !freebsd && !netbsd && !openbsd

// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package peeractive

func checkOrderly(PeerClose) error { return nil }

func checkReset(PeerClose) error { return nil }
