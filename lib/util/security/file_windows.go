// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

//go:build windows

package security

import "os"

func openSecretFile(path string) (*os.File, error) {
	return os.Open(path)
}

func ownedByCurrentUser(os.FileInfo) bool {
	return true
}

func checkOpenedFileDir(*os.File, os.FileInfo, string) error {
	return nil
}
