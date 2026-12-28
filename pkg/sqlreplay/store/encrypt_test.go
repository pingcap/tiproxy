// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAes256(t *testing.T) {
	// prepare a file
	dir := t.TempDir()
	path := filepath.Join(dir, "test")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	require.NoError(t, err)

	// write with encryption
	key := genAesKey()
	aesWriter, err := newAESGCMWriter(file, key, "test")
	require.NoError(t, err)
	n, err := aesWriter.Write([]byte("test"))
	require.Equal(t, 4, n)
	require.NoError(t, err)
	require.NoError(t, aesWriter.Close())
	// aesWriter has closed the file
	require.Error(t, file.Close())

	// read directly, the data is encrypted
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Greater(t, len(data), 4)
	require.Equal(t, encryptMagic, string(data[:len(encryptMagic)]))

	// read with decryption
	file, err = os.OpenFile(path, os.O_RDONLY, 0600)
	require.NoError(t, err)
	defer file.Close()
	aesReader, err := newReaderWithEncryptOpts(file, EncryptAesGCM, key, "test")
	require.NoError(t, err)
	data = make([]byte, 100)
	n, err = io.ReadFull(aesReader, data)
	require.Equal(t, len("test"), n)
	require.ErrorContains(t, err, "EOF")
	require.Equal(t, []byte("test"), data[:n])
}

func TestEncryptWriteFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "traffic")
	require.NoError(t, os.WriteFile(path, nil, 0600))
	file, err := os.Open(path)
	require.NoError(t, err)
	writer, err := newAESGCMWriter(file, genAesKey(), "traffic")
	require.NoError(t, err)
	_, writeErr := writer.Write(make([]byte, gcmChunkSize))
	require.Error(t, writeErr)
	// Compression may encounter a write error only while closing its buffer.
	// The encryptor must preserve it even if closing the underlying file succeeds.
	require.ErrorIs(t, writer.Close(), writeErr)
}

func TestEncryptOpts(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test")
	aesKey := genAesKey()

	tests := []struct {
		method string
		key    []byte
	}{
		{EncryptPlain, nil},
		{"", nil},
		{EncryptAes, aesKey},
		{EncryptAesGCM, aesKey},
	}
	for i, test := range tests {
		// write
		file, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
		require.NoError(t, err)
		writer, err := newWriterWithEncryptOpts(file, test.method, test.key, "test")
		require.NoError(t, err, "case %d", i)
		n, err := writer.Write([]byte("test"))
		require.NoError(t, err)
		require.Equal(t, 4, n)
		require.NoError(t, writer.Close())

		// read
		file, err = os.OpenFile(path, os.O_RDONLY, 0600)
		require.NoError(t, err)
		reader, err := newReaderWithEncryptOpts(file, test.method, test.key, "test")
		require.NoError(t, err)
		data := make([]byte, 100)
		n, err = io.ReadFull(reader, data)
		require.Equal(t, 4, n)
		require.ErrorContains(t, err, "EOF")
		require.Equal(t, []byte("test"), data[:n])
	}
}

func TestLoadKey(t *testing.T) {
	dir := t.TempDir()
	key := genAesKey()

	keyFile := filepath.Join(dir, "key")
	require.NoError(t, os.WriteFile(keyFile, key, 0600))
	invalidKeyFile := filepath.Join(dir, "invalid")
	require.NoError(t, os.WriteFile(invalidKeyFile, []byte("invalid"), 0600))
	noKeyFile := filepath.Join(dir, "nonexist")
	longKeyFile := filepath.Join(dir, "valid")
	longKey := make([]byte, 33)
	copy(longKey, key)
	longKey[32] = '\n'
	require.NoError(t, os.WriteFile(longKeyFile, longKey, 0600))

	tests := []struct {
		method  string
		keyFile string
		err     bool
		nilKey  bool
	}{
		{"unknown", keyFile, true, false},
		{EncryptAes, "", true, false},
		{EncryptAes, noKeyFile, true, false},
		{EncryptAes, invalidKeyFile, true, false},
		{EncryptAes, keyFile, false, false},
		{EncryptAes, longKeyFile, false, false},
		{EncryptAesGCM, keyFile, false, false},
		{EncryptPlain, "", false, true},
		{EncryptPlain, keyFile, false, false},
		{"", keyFile, false, false},
		{EncryptPlain, noKeyFile, true, false},
	}
	for i, test := range tests {
		actual, err := LoadEncryptionKey(test.method, test.keyFile)
		if test.err {
			require.Error(t, err, "case %d", i)
		} else if test.nilKey {
			require.NoError(t, err, "case %d", i)
			require.Nil(t, actual, "case %d", i)
		} else {
			require.Equal(t, key, actual, "case %d", i)
		}
	}
}

func TestReadEncryptionKeyFileRejectsOpenPermissions(t *testing.T) {
	dir := t.TempDir()
	key := genAesKey()
	path := filepath.Join(dir, "key")
	require.NoError(t, os.WriteFile(path, key, 0o600))
	got, err := ReadEncryptionKeyFile(path)
	require.NoError(t, err)
	require.Equal(t, key, got)

	if runtime.GOOS == "windows" {
		return
	}
	require.NoError(t, os.Chmod(path, 0o644))
	_, err = ReadEncryptionKeyFile(path)
	require.ErrorContains(t, err, "accessible only by its owner")
}

func TestFindEncryptionKeyAfterRotation(t *testing.T) {
	dir := t.TempDir()
	oldKey := genAesKey()
	newKey := make([]byte, 32)
	for i := range newKey {
		newKey[i] = byte(255 - i)
	}
	oldPath := filepath.Join(dir, "old.key")
	newPath := filepath.Join(dir, "new.key")
	require.NoError(t, os.WriteFile(oldPath, oldKey, 0o600))
	require.NoError(t, os.WriteFile(newPath, newKey, 0o600))

	meta := NewMeta(0, 1, 0, EncryptAesGCM)
	require.NoError(t, meta.Sign(oldKey))

	got, err := FindEncryptionKey(*meta, newPath, []string{oldPath})
	require.NoError(t, err)
	require.Equal(t, oldKey, got)

	missing := filepath.Join(dir, "retired.key")
	got, err = FindEncryptionKey(*meta, newPath, []string{missing, oldPath})
	require.NoError(t, err)
	require.Equal(t, oldKey, got)
	_, err = FindEncryptionKey(*meta, newPath, []string{missing})
	require.ErrorIs(t, err, os.ErrNotExist)

	_, err = FindEncryptionKey(*meta, newPath, nil)
	require.ErrorContains(t, err, "authentication failed")
}

func TestEncryptRejectsTamper(t *testing.T) {
	key := genAesKey()
	plain := bytes.Repeat([]byte("traffic"), gcmChunkSize/7+2)
	dir := t.TempDir()
	path := filepath.Join(dir, "traffic-1.log")
	require.NoError(t, writeEncrypted(t, path, key, "traffic-1.log", plain))

	file, err := os.Open(path)
	require.NoError(t, err)
	got, err := decryptAESGCM(file, key, "traffic-1.log")
	require.NoError(t, err)
	require.Equal(t, plain, got)
	require.NoError(t, file.Close())

	original, err := os.ReadFile(path)
	require.NoError(t, err)

	tampered := append([]byte(nil), original...)
	tampered[len(encryptMagic)+gcmNoncePrefixLen+10] ^= 0x01
	require.NoError(t, os.WriteFile(path, tampered, 0600))
	assertDecryptRejected(t, path, key, "traffic-1.log")

	truncated := original[:len(original)-8]
	require.NoError(t, os.WriteFile(path, truncated, 0600))
	assertDecryptRejected(t, path, key, "traffic-1.log")

	badNonce := append([]byte(nil), original...)
	badNonce[len(encryptMagic)] ^= 0xff
	require.NoError(t, os.WriteFile(path, badNonce, 0600))
	assertDecryptRejected(t, path, key, "traffic-1.log")

	require.NoError(t, os.WriteFile(path, original, 0600))
	assertDecryptRejected(t, path, key, "traffic-2.log")

	legacy := append([]byte("not-gcm-"), bytes.Repeat([]byte{1}, 32)...)
	require.NoError(t, os.WriteFile(path, legacy, 0600))
	file, err = os.Open(path)
	require.NoError(t, err)
	got, err = decryptAESGCM(file, key, "traffic-1.log")
	require.Nil(t, got)
	require.ErrorContains(t, err, "not authenticated AES-256-GCM")
	require.NoError(t, file.Close())

	got, err = decryptAESGCM(failRead{}, key, "traffic-1.log")
	require.Nil(t, got)
	require.ErrorIs(t, err, io.ErrClosedPipe)
}

type failRead struct{}

func (failRead) Read([]byte) (int, error) {
	return 0, io.ErrClosedPipe
}

func TestEncryptRejectsReorderedChunks(t *testing.T) {
	key := genAesKey()
	plain := bytes.Repeat([]byte("abc"), gcmChunkSize)
	dir := t.TempDir()
	path := filepath.Join(dir, "traffic-1.log")
	require.NoError(t, writeEncrypted(t, path, key, "traffic-1.log", plain))
	data, err := os.ReadFile(path)
	require.NoError(t, err)

	headerLen := len(encryptMagic) + gcmNoncePrefixLen
	first, rest, ok := splitChunk(data[headerLen:])
	require.True(t, ok)
	second, tail, ok := splitChunk(rest)
	require.True(t, ok)
	reordered := append([]byte(nil), data[:headerLen]...)
	reordered = append(reordered, second...)
	reordered = append(reordered, first...)
	reordered = append(reordered, tail...)
	require.NoError(t, os.WriteFile(path, reordered, 0600))
	assertDecryptRejected(t, path, key, "traffic-1.log")
}

func writeEncrypted(t *testing.T, path string, key []byte, fileName string, plain []byte) error {
	t.Helper()
	file, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	writer, err := newAESGCMWriter(file, key, fileName)
	if err != nil {
		_ = file.Close()
		return err
	}
	if _, err = writer.Write(plain); err != nil {
		_ = writer.Close()
		return err
	}
	return writer.Close()
}

func assertDecryptRejected(t *testing.T, path string, key []byte, fileName string) {
	t.Helper()
	file, err := os.Open(path)
	require.NoError(t, err)
	defer file.Close()
	got, err := decryptAESGCM(file, key, fileName)
	require.Nil(t, got)
	require.Error(t, err)
}

func splitChunk(data []byte) (chunk, rest []byte, ok bool) {
	if len(data) < 5 {
		return nil, nil, false
	}
	n := int(binary.BigEndian.Uint32(data[1:5]))
	frame := 5 + n + 16
	if len(data) < frame {
		return nil, nil, false
	}
	return data[:frame], data[frame:], true
}

func genAesKey() []byte {
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i)
	}
	return key
}
