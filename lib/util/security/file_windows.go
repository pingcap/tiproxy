// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

//go:build windows

package security

import "os"

func ownedByCurrentUser(os.FileInfo) bool {
	return true
}

func checkOpenedFileDir(*os.File, os.FileInfo, string) error {
	return nil
}
