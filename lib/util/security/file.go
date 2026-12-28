// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package security

import (
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"

	"github.com/pingcap/tiproxy/lib/util/errors"
)

// ReadOwnerOnlyFile reads path after checking that it is a regular file owned by
// the current user and inaccessible to group and other users. The permission
// check and the read use the same open file descriptor.
func ReadOwnerOnlyFile(path string) ([]byte, error) {
	file, err := os.Open(path)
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
		if err := checkOwnerOnlyDir(filepath.Dir(path)); err != nil {
			return nil, err
		}
	}
	data, err := io.ReadAll(file)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return data, nil
}

// ReadOwnerOnlyString reads an owner-only file and strips a trailing newline.
func ReadOwnerOnlyString(path string) (string, error) {
	data, err := ReadOwnerOnlyFile(path)
	if err != nil {
		return "", err
	}
	return strings.TrimRight(string(data), "\r\n"), nil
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
	st, ok := info.Sys().(*syscall.Stat_t)
	if ok && int(st.Uid) != os.Geteuid() {
		return errors.Errorf("%s must be owned by the current user", path)
	}
	return nil
}

func checkOwnerOnlyDir(dir string) error {
	info, err := os.Stat(dir)
	if err != nil {
		return errors.WithStack(err)
	}
	if info.Mode().Perm()&0o022 != 0 {
		return errors.Errorf("%s must not be writable by group or others, got mode %04o", dir, info.Mode().Perm())
	}
	return nil
}
