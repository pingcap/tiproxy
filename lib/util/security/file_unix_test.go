// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package security

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestReadOwnerOnlyFileSearchOnlyDirectory(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "secret")
	require.NoError(t, os.WriteFile(path, []byte("secret\n"), 0o600))
	require.NoError(t, os.Chmod(dir, 0o300))
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	got, err := ReadOwnerOnlyString(path)
	require.NoError(t, err)
	require.Equal(t, "secret", got)
}

func TestReadOwnerOnlyFileFollowsRelativeSymlink(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "secret")
	require.NoError(t, os.WriteFile(path, []byte("secret\n"), 0o600))
	link := filepath.Join(dir, "link")
	require.NoError(t, os.Symlink("secret", link))

	got, err := ReadOwnerOnlyString(link)
	require.NoError(t, err)
	require.Equal(t, "secret", got)
}

func TestReadOwnerOnlyFileKeepsDeletedSuffixName(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "secret (deleted)")
	require.NoError(t, os.WriteFile(path, []byte("kept\n"), 0o600))

	got, err := ReadOwnerOnlyString(path)
	require.NoError(t, err)
	require.Equal(t, "kept", got)
}

func TestReadOwnerOnlyFileRejectsFIFOWithoutBlocking(t *testing.T) {
	dir := t.TempDir()
	fifo := filepath.Join(dir, "fifo")
	require.NoError(t, syscall.Mkfifo(fifo, 0o600))

	done := make(chan error, 1)
	go func() {
		_, err := ReadOwnerOnlyFile(fifo)
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorContains(t, err, "not a regular file")
	case <-time.After(2 * time.Second):
		t.Fatal("reading a FIFO blocked")
	}
}
