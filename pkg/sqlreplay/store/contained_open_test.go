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

func TestOpenTrafficFileRejectsEscapingSymlink(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "traffic-2026-01-01T00-00-00.000.log"), []byte("inside"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(outside, "secret.log"), []byte("outside-secret"), 0o644))
	require.NoError(t, os.Symlink(filepath.Join(outside, "secret.log"), filepath.Join(dir, "tidb-audit-2026-01-01T00-00-00.log")))
	require.NoError(t, os.Symlink(filepath.Join(outside, "secret.log"), filepath.Join(dir, "meta")))

	st, err := NewStorage(dir)
	require.NoError(t, err)
	defer st.Close()

	allowed := []string{dir}
	reader, err := openTrafficFile(context.Background(), st, "traffic-2026-01-01T00-00-00.000.log", &storeapi.ReaderOption{}, allowed)
	require.NoError(t, err)
	data, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, "inside", string(data))
	require.NoError(t, reader.Close())

	_, err = openTrafficFile(context.Background(), st, "tidb-audit-2026-01-01T00-00-00.log", &storeapi.ReaderOption{}, allowed)
	require.Error(t, err)
	_, err = readTrafficFile(context.Background(), st, "meta", allowed)
	require.Error(t, err)
}

func TestOpenTrafficFileKeepsInDirSymlink(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "traffic-2026-01-01T00-00-00.000.log"), []byte("inside"), 0o644))
	require.NoError(t, os.Symlink("traffic-2026-01-01T00-00-00.000.log", filepath.Join(dir, "alias.log")))
	require.NoError(t, os.Symlink(filepath.Join(dir, "traffic-2026-01-01T00-00-00.000.log"), filepath.Join(dir, "abs-alias.log")))

	st, err := NewStorage(dir)
	require.NoError(t, err)
	defer st.Close()

	data, err := readTrafficFile(context.Background(), st, "alias.log", []string{dir})
	require.NoError(t, err)
	require.Equal(t, "inside", string(data))

	data, err = readTrafficFile(context.Background(), st, "abs-alias.log", nil)
	require.NoError(t, err)
	require.Equal(t, "inside", string(data))
}

func TestOpenTrafficFileAllowlistReplacement(t *testing.T) {
	allowed := t.TempDir()
	job := filepath.Join(allowed, "job")
	require.NoError(t, os.Mkdir(job, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(job, "traffic.log"), []byte("first"), 0o644))

	st, err := NewStorage(job)
	require.NoError(t, err)
	defer st.Close()

	data, err := readTrafficFile(context.Background(), st, "traffic.log", []string{allowed})
	require.NoError(t, err)
	require.Equal(t, "first", string(data))

	require.NoError(t, os.RemoveAll(job))
	require.NoError(t, os.Mkdir(job, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(job, "traffic.log"), []byte("replaced"), 0o644))
	data, err = readTrafficFile(context.Background(), st, "traffic.log", []string{allowed})
	require.NoError(t, err)
	require.Equal(t, "replaced", string(data))

	outside := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outside, "traffic.log"), []byte("outside"), 0o644))
	require.NoError(t, os.RemoveAll(job))
	require.NoError(t, os.Symlink(outside, job))
	_, err = readTrafficFile(context.Background(), st, "traffic.log", []string{allowed})
	require.Error(t, err)
}

func TestOpenTrafficFileRejectsEmptyServiceAllowlist(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "traffic.log"), []byte("inside"), 0o644))
	st, err := NewStorage(dir)
	require.NoError(t, err)
	defer st.Close()

	_, err = readTrafficFile(context.Background(), st, "traffic.log", []string{})
	require.Error(t, err)
}

func TestCreateTrafficFileRejectsEscapingSymlink(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outside, "secret.log"), []byte("outside"), 0o644))
	require.NoError(t, os.Symlink(filepath.Join(outside, "secret.log"), filepath.Join(dir, "traffic.log")))

	st, err := NewStorage(dir)
	require.NoError(t, err)
	defer st.Close()

	allowed := []string{dir}
	_, err = createTrafficFile(context.Background(), st, "traffic.log", &storeapi.WriterOption{}, allowed)
	require.Error(t, err)
	data, err := os.ReadFile(filepath.Join(outside, "secret.log"))
	require.NoError(t, err)
	require.Equal(t, "outside", string(data))

	require.NoError(t, os.Remove(filepath.Join(dir, "traffic.log")))
	require.NoError(t, os.Symlink(filepath.Join(outside, "secret.log"), filepath.Join(dir, "meta")))
	_ = writeTrafficFile(context.Background(), st, "meta", []byte("inside"), allowed)
	data, err = os.ReadFile(filepath.Join(outside, "secret.log"))
	require.NoError(t, err)
	require.Equal(t, "outside", string(data))
}

func TestOpenLocalFileRejectsEscapingSymlink(t *testing.T) {
	allowed := t.TempDir()
	outside := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outside, "secret.log"), []byte("outside"), 0o644))
	link := filepath.Join(allowed, "checkpoint.json")
	require.NoError(t, os.Symlink(filepath.Join(outside, "secret.log"), link))

	_, err := OpenLocalFile(link, os.O_RDONLY, 0, []string{allowed})
	require.Error(t, err)
	data, err := os.ReadFile(filepath.Join(outside, "secret.log"))
	require.NoError(t, err)
	require.Equal(t, "outside", string(data))
}
