// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package security

import (
	"io"
	"os"
	"runtime"
	"strings"

	"github.com/pingcap/tiproxy/lib/util/errors"
)

// ReadOwnerOnlyFile reads path after checking that it is a regular file owned by
// the current user and inaccessible to group and other users. The permission
// check and the read use the same open file descriptor.
func ReadOwnerOnlyFile(path string) ([]byte, error) {
	file, err := openSecretFile(path)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if err := checkOwnerOnly(path, info); err != nil {
		return nil, err
	}
	if runtime.GOOS != "windows" {
		if err := checkOpenedFileDir(file, info, path); err != nil {
			return nil, err
		}
	}
	data, err := io.ReadAll(file)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return data, nil
}

// ReadOwnerOnlyString reads an owner-only file and strips one trailing newline.
// Other leading or trailing whitespace is kept so a password file can contain spaces.
func ReadOwnerOnlyString(path string) (string, error) {
	data, err := ReadOwnerOnlyFile(path)
	if err != nil {
		return "", err
	}
	return trimOneTrailingNewline(string(data)), nil
}

func trimOneTrailingNewline(s string) string {
	if strings.HasSuffix(s, "\r\n") {
		return strings.TrimSuffix(s, "\r\n")
	}
	if strings.HasSuffix(s, "\n") {
		return strings.TrimSuffix(s, "\n")
	}
	if strings.HasSuffix(s, "\r") {
		return strings.TrimSuffix(s, "\r")
	}
	return s
}

func checkOwnerOnly(path string, info os.FileInfo) error {
	if !info.Mode().IsRegular() {
		return errors.Errorf("%s is not a regular file", path)
	}
	if runtime.GOOS == "windows" {
		return nil
	}
	if info.Mode().Perm()&0o077 != 0 {
		return errors.Errorf("%s must be accessible only by its owner, got mode %04o", path, info.Mode().Perm())
	}
	if !ownedByCurrentUser(info) {
		return errors.Errorf("%s must be owned by the current user", path)
	}
	return nil
}
