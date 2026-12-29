// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

//go:build freebsd

package security

import "golang.org/x/sys/unix"

func openSearchDir(path string) (int, error) {
	return unix.Open(path, unix.O_SEARCH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
}
