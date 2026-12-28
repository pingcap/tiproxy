// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package security

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReadOwnerOnlyFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "secret")
	require.NoError(t, os.WriteFile(path, []byte("secret\n"), 0o600))

	got, err := ReadOwnerOnlyString(path)
	require.NoError(t, err)
	require.Equal(t, "secret", got)

	_, err = ReadOwnerOnlyFile(filepath.Join(dir, "missing"))
	require.Error(t, err)
	_, err = ReadOwnerOnlyFile(dir)
	require.ErrorContains(t, err, "not a regular file")

	if runtime.GOOS == "windows" {
		return
	}
	require.NoError(t, os.Chmod(path, 0o644))
	_, err = ReadOwnerOnlyFile(path)
	require.ErrorContains(t, err, "accessible only by its owner")

	require.NoError(t, os.Chmod(path, 0o600))
	link := filepath.Join(t.TempDir(), "link")
	require.NoError(t, os.Symlink(path, link))
	require.NoError(t, os.Chmod(dir, 0o777))
	_, err = ReadOwnerOnlyFile(path)
	require.ErrorContains(t, err, "must not be writable by group or others")
	_, err = ReadOwnerOnlyFile(link)
	require.ErrorContains(t, err, "must not be writable by group or others")
}

func TestReadOwnerOnlyStringKeepsPasswordWhitespace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "secret")
	require.NoError(t, os.WriteFile(path, []byte(" password \n\r\n"), 0o600))
	got, err := ReadOwnerOnlyString(path)
	require.NoError(t, err)
	require.Equal(t, " password \n", got)
}
