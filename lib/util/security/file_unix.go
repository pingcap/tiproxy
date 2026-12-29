// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package security

import (
	"os"
	"strings"
	"syscall"

	"github.com/pingcap/tiproxy/lib/util/errors"
	"golang.org/x/sys/unix"
)

const maxSecretSymlinks = 40

func openSecretFile(path string) (*os.File, error) {
	// O_NONBLOCK lets a FIFO fail the regular-file check instead of waiting for a writer.
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}

// checkOpenedFileDir validates the directory of the file that was actually opened.
// It walks path with directory descriptors so the permission check and the identity
// check stay on the same directory, including when the original name is a symlink.
func checkOpenedFileDir(_ *os.File, openedInfo os.FileInfo, path string) error {
	if unlinked(openedInfo) {
		return errors.Errorf("%s was deleted", path)
	}

	current := path
	followed := 0
	for {
		// Split without cleaning so ".." stays for the kernel to resolve after
		// directory symlinks. filepath.Dir and filepath.Join would rewrite
		// "alias/../secret" before that happens.
		dirPath, base := splitSecretPath(current)
		dirFD, err := openSearchDir(dirPath)
		if err != nil {
			return errors.WithStack(err)
		}

		var st unix.Stat_t
		if err := unix.Fstatat(dirFD, base, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			unix.Close(dirFD)
			return errors.WithStack(err)
		}
		if st.Mode&unix.S_IFMT == unix.S_IFLNK {
			followed++
			if followed > maxSecretSymlinks {
				unix.Close(dirFD)
				return errors.Errorf("%s has too many symlinks", path)
			}
			target, err := readlinkat(dirFD, base)
			unix.Close(dirFD)
			if err != nil {
				return err
			}
			if strings.HasPrefix(target, "/") {
				current = target
			} else {
				current = joinSecretPath(dirPath, target)
			}
			continue
		}

		var dirStat unix.Stat_t
		if err := unix.Fstat(dirFD, &dirStat); err != nil {
			unix.Close(dirFD)
			return errors.WithStack(err)
		}
		if dirStat.Mode&0o022 != 0 {
			unix.Close(dirFD)
			return errors.Errorf("%s must not be writable by group or others, got mode %04o", dirPath, dirStat.Mode&0o777)
		}

		linkedFD, err := unix.Openat(dirFD, base, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
		unix.Close(dirFD)
		if err != nil {
			return errors.WithStack(err)
		}
		linked := os.NewFile(uintptr(linkedFD), current)
		linkedInfo, err := linked.Stat()
		linked.Close()
		if err != nil {
			return errors.WithStack(err)
		}
		if !os.SameFile(openedInfo, linkedInfo) {
			return errors.Errorf("%s changed while it was being read", path)
		}
		return nil
	}
}

func splitSecretPath(path string) (string, string) {
	i := strings.LastIndexByte(path, '/')
	switch {
	case i < 0:
		return ".", path
	case i == 0:
		return "/", path[1:]
	default:
		return path[:i], path[i+1:]
	}
}

func joinSecretPath(dir, elem string) string {
	if dir == "/" {
		return "/" + elem
	}
	return dir + "/" + elem
}

func readlinkat(dirFD int, name string) (string, error) {
	for size := 256; size <= 16*1024; size *= 2 {
		buf := make([]byte, size)
		n, err := unix.Readlinkat(dirFD, name, buf)
		if err != nil {
			return "", errors.WithStack(err)
		}
		if n < size {
			return string(buf[:n]), nil
		}
	}
	return "", errors.Errorf("symlink %s is too long", name)
}

func ownedByCurrentUser(info os.FileInfo) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return !ok || int(st.Uid) == os.Geteuid()
}

func unlinked(info os.FileInfo) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return ok && st.Nlink == 0
}
