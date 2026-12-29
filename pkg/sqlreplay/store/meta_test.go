// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMeta(t *testing.T) {
	dir := t.TempDir()
	storage, err := NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	for range 2 {
		m1 := Meta{
			Duration: 10 * time.Second,
			Cmds:     100,
		}
		require.NoError(t, m1.Write(storage, nil))
		m2 := Meta{}
		require.NoError(t, m2.Read(storage, nil))
		require.Equal(t, m1, m2)
	}

	m3 := Meta{}
	require.NoError(t, os.Remove(filepath.Join(dir, metaFile)))
	require.Error(t, m3.Read(storage, nil))
}

func TestMetaMAC(t *testing.T) {
	dir := t.TempDir()
	storage, err := NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	key := genAesKey()
	m1 := NewMeta(10*time.Second, 100, 2, EncryptAesGCM)
	m1.Files = []FileInfo{{Name: "traffic-1.log", Size: 10}}
	require.NoError(t, m1.Sign(key))
	require.NotEmpty(t, m1.MAC)
	require.NoError(t, m1.Write(storage, nil))

	m2 := Meta{}
	require.NoError(t, m2.Read(storage, nil))
	require.NoError(t, m2.VerifyMAC(key))
	require.Equal(t, *m1, m2)

	m2.EncryptMethod = ""
	require.ErrorContains(t, m2.VerifyMAC(key), "authentication failed")
	m2.EncryptMethod = EncryptAesGCM
	m2.Files[0].Size = 11
	require.ErrorContains(t, m2.VerifyMAC(key), "authentication failed")

	m2.Files[0].Size = 10
	m2.MAC = ""
	require.ErrorContains(t, m2.VerifyMAC(key), "no authentication tag")
}

func TestIndexTrafficFiles(t *testing.T) {
	indexed, err := IndexTrafficFiles(nil)
	require.NoError(t, err)
	require.Empty(t, indexed)

	indexed, err = IndexTrafficFiles([]FileInfo{{Name: "traffic-1.log", Size: 4}})
	require.NoError(t, err)
	require.Equal(t, int64(4), indexed["traffic-1.log"])

	_, err = IndexTrafficFiles([]FileInfo{{Name: ""}})
	require.ErrorContains(t, err, "empty file name")
	_, err = IndexTrafficFiles([]FileInfo{{Name: "traffic-1.log"}, {Name: "traffic-1.log"}})
	require.ErrorContains(t, err, "more than once")
}

func TestPrecheckMeta(t *testing.T) {
	dir := t.TempDir()
	storage, err := NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	require.NoError(t, PreCheckMeta(storage, nil))
	traffic := filepath.Join(dir, "traffic-2026-12-16T12-00-00.log")
	require.NoError(t, os.WriteFile(traffic, []byte("failed capture"), 0600))
	require.ErrorContains(t, PreCheckMeta(storage, nil), "already exists")
	require.NoError(t, os.Remove(traffic))
	f, err := os.Create(filepath.Join(dir, metaFile))
	require.NoError(t, err)
	require.NoError(t, f.Close())
	require.Error(t, PreCheckMeta(storage, nil))
}
