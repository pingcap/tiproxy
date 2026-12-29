// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package security

import (
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
	"unsafe"

	"github.com/pingcap/tiproxy/lib/util/errors"
	"golang.org/x/sys/unix"
)

func openSecretFile(path string) (*os.File, error) {
	// O_NONBLOCK lets a FIFO fail the regular-file check instead of waiting for a writer.
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}

// checkOpenedFileDir validates the directory of the file that was actually opened.
// The opened descriptor keeps that identity even if the original pathname is retargeted.
func checkOpenedFileDir(file *os.File, openedInfo os.FileInfo, path string) error {
	if unlinked(openedInfo) {
		return errors.Errorf("%s was deleted", path)
	}
	openedPath, err := openedFilePath(file)
	if err != nil {
		return err
	}
	dirPath := filepath.Dir(openedPath)
	dirFD, err := openSearchDir(dirPath)
	if err != nil {
		if runtime.GOOS != "linux" && errors.Is(err, unix.EACCES) {
			return checkOpenedFileDirByStat(openedPath, openedInfo, path)
		}
		return errors.WithStack(err)
	}
	defer unix.Close(dirFD)

	var dirStat unix.Stat_t
	if err := unix.Fstat(dirFD, &dirStat); err != nil {
		return errors.WithStack(err)
	}
	if dirStat.Mode&0o022 != 0 {
		return errors.Errorf("%s must not be writable by group or others, got mode %04o", dirPath, dirStat.Mode&0o777)
	}

	linkedFD, err := unix.Openat(dirFD, filepath.Base(openedPath), unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return errors.WithStack(err)
	}
	linked := os.NewFile(uintptr(linkedFD), openedPath)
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

// checkOpenedFileDirByStat is used on platforms that cannot open a search-only directory.
func checkOpenedFileDirByStat(openedPath string, openedInfo os.FileInfo, path string) error {
	dirPath := filepath.Dir(openedPath)
	dirInfo, err := os.Stat(dirPath)
	if err != nil {
		return errors.WithStack(err)
	}
	if dirInfo.Mode().Perm()&0o022 != 0 {
		return errors.Errorf("%s must not be writable by group or others, got mode %04o", dirPath, dirInfo.Mode().Perm())
	}
	linked, err := openSecretFile(openedPath)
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

func unlinked(info os.FileInfo) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return ok && st.Nlink == 0
}

func openedFilePath(file *os.File) (string, error) {
	switch runtime.GOOS {
	case "linux":
		path, err := os.Readlink("/proc/self/fd/" + strconv.Itoa(int(file.Fd())))
		if err != nil {
			return "", errors.Wrapf(err, "resolve opened secret file through /proc; directory check requires procfs")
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
