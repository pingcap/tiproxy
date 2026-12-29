// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/stretchr/testify/require"
)

func TestContainedLocalStorageRejectsEscapingSymlink(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "traffic-2026-01-01T00-00-00.000.log"), []byte("inside"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(outside, "secret.log"), []byte("outside-secret"), 0o644))
	require.NoError(t, os.Symlink(filepath.Join(outside, "secret.log"), filepath.Join(dir, "tidb-audit-2026-01-01T00-00-00.log")))
	require.NoError(t, os.Symlink(filepath.Join(outside, "secret.log"), filepath.Join(dir, "meta")))

	st, err := NewStorage(dir)
	require.NoError(t, err)
	defer st.Close()

	reader, err := st.Open(context.Background(), "traffic-2026-01-01T00-00-00.000.log", &storeapi.ReaderOption{})
	require.NoError(t, err)
	data, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, "inside", string(data))
	require.NoError(t, reader.Close())

	_, err = st.Open(context.Background(), "tidb-audit-2026-01-01T00-00-00.log", &storeapi.ReaderOption{})
	require.Error(t, err)
	_, err = st.ReadFile(context.Background(), "meta")
	require.Error(t, err)

	var names []string
	require.NoError(t, st.WalkDir(context.Background(), nil, func(name string, _ int64) error {
		names = append(names, name)
		return nil
	}))
	require.Equal(t, []string{"traffic-2026-01-01T00-00-00.000.log"}, names)
}

func TestContainedLocalStorageKeepsInDirSymlink(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "traffic-2026-01-01T00-00-00.000.log"), []byte("inside"), 0o644))
	require.NoError(t, os.Symlink("traffic-2026-01-01T00-00-00.000.log", filepath.Join(dir, "alias.log")))

	st, err := NewStorage(dir)
	require.NoError(t, err)
	defer st.Close()

	data, err := st.ReadFile(context.Background(), "alias.log")
	require.NoError(t, err)
	require.Equal(t, "inside", string(data))
}
