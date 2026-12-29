// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

//go:build darwin

package security

import "golang.org/x/sys/unix"

func openSearchDir(path string) (int, error) {
	// O_SEARCH opens a directory with only search permission, so a 0300 directory
	// can still be checked through the same descriptor used for openat.
	const oSearch = 0x40000000
	return unix.Open(path, oSearch|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
}
