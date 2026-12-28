// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package security

import (
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"unsafe"

	"github.com/pingcap/tiproxy/lib/util/errors"
)

// checkOpenedFileDir validates the directory of the file that was actually opened.
// The opened descriptor keeps that identity even if the original pathname is retargeted.
func checkOpenedFileDir(file *os.File, openedInfo os.FileInfo, path string) error {
	openedPath, err := openedFilePath(file)
	if err != nil {
		return err
	}
	dirPath := filepath.Dir(openedPath)
	dir, err := os.Open(dirPath)
	if err != nil {
		return errors.WithStack(err)
	}
	defer dir.Close()

	dirInfo, err := dir.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	if dirInfo.Mode().Perm()&0o022 != 0 {
		return errors.Errorf("%s must not be writable by group or others, got mode %04o", dirPath, dirInfo.Mode().Perm())
	}

	linked, err := os.Open(openedPath)
	if err != nil {
		return errors.WithStack(err)
	}
	defer linked.Close()
	linkedInfo, err := linked.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	if !os.SameFile(openedInfo, linkedInfo) {
		return errors.Errorf("%s changed while it was being read", path)
	}
	return nil
}

func ownedByCurrentUser(info os.FileInfo) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return !ok || int(st.Uid) == os.Geteuid()
}

func openedFilePath(file *os.File) (string, error) {
	switch runtime.GOOS {
	case "linux":
		path, err := os.Readlink("/proc/self/fd/" + strconv.Itoa(int(file.Fd())))
		if err != nil {
			return "", errors.WithStack(err)
		}
		if strings.HasSuffix(path, " (deleted)") {
			return "", errors.Errorf("opened file %s was deleted", path)
		}
		return path, nil
	case "darwin":
		return darwinOpenedFilePath(file)
	default:
		return "", errors.Errorf("cannot resolve the opened file path on %s", runtime.GOOS)
	}
}

func darwinOpenedFilePath(file *os.File) (string, error) {
	// F_GETPATH writes the vnode path of this descriptor, not a second lookup of the original name.
	const fGetPath = 50
	buf := make([]byte, 1024)
	_, _, errno := syscall.Syscall(syscall.SYS_FCNTL, file.Fd(), fGetPath, uintptr(unsafe.Pointer(&buf[0])))
	if errno != 0 {
		return "", errors.WithStack(errno)
	}
	n := 0
	for n < len(buf) && buf[n] != 0 {
		n++
	}
	if n == 0 {
		return "", errors.New("opened file path is empty")
	}
	return string(buf[:n]), nil
}
