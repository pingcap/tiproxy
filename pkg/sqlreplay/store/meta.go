// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tiproxy/lib/util/errors"
)

const (
	metaFile = "meta"
	version  = "v1"
)

// FileInfo is one rotated traffic file covered by the meta authentication tag.
type FileInfo struct {
	Name string `json:"Name"`
	Size int64  `json:"Size"`
}

type Meta struct {
	Version       string
	Duration      time.Duration
	Cmds          uint64
	FilteredCmds  uint64     `json:"FilteredCmds,omitempty"`
	EncryptMethod string     `json:"EncryptMethod,omitempty"`
	Files         []FileInfo `json:"Files,omitempty"`
	// MAC is hex HMAC-SHA256 over the other fields. It is set only when a key is configured.
	MAC string `json:"MAC,omitempty"`
}

func NewMeta(duration time.Duration, cmds, filteredCmds uint64, EncryptMethod string) *Meta {
	return &Meta{
		Version:       version,
		Duration:      duration,
		Cmds:          cmds,
		FilteredCmds:  filteredCmds,
		EncryptMethod: EncryptMethod,
	}
}

func (m *Meta) Write(externalStorage storeapi.Storage) error {
	b, err := json.Marshal(m)
	if err != nil {
		return errors.WithStack(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	if err = externalStorage.WriteFile(ctx, metaFile, b); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

func (m *Meta) Read(externalStorage storeapi.Storage) error {
	return m.read(externalStorage, nil)
}

func (m *Meta) read(externalStorage storeapi.Storage, allowedDirs []string) error {
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	b, err := readTrafficFile(ctx, externalStorage, metaFile, allowedDirs)
	if err != nil {
		return errors.WithStack(err)
	}
	if err = json.Unmarshal(b, m); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

// ReadMetaIfExists reads meta when the file is present.
func ReadMetaIfExists(externalStorage storeapi.Storage) (*Meta, bool, error) {
	return ReadMetaIfExistsInDirs(externalStorage, nil)
}

// ReadMetaIfExistsInDirs reads meta through the local allowlist when dirs are set.
func ReadMetaIfExistsInDirs(externalStorage storeapi.Storage, allowedDirs []string) (*Meta, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	exists, err := trafficFileExists(ctx, externalStorage, metaFile, allowedDirs)
	cancel()
	if err != nil {
		return nil, false, errors.Wrapf(err, "check meta file failed")
	}
	if !exists {
		return nil, false, nil
	}
	m := new(Meta)
	if err = m.read(externalStorage, allowedDirs); err != nil {
		return nil, true, err
	}
	return m, true, nil
}

// Sign sets MAC over the other meta fields. key is the 32-byte operator key.
func (m *Meta) Sign(key []byte) error {
	mac, err := m.computeMAC(key)
	if err != nil {
		return err
	}
	m.MAC = hex.EncodeToString(mac)
	return nil
}

// VerifyMAC checks MAC and reports a missing tag. It does not trust EncryptMethod on failure.
// Meta written before HMAC existed is rejected when a key is configured. There is no
// path that treats that meta, or the old CTR ciphertext, as readable input.
func (m *Meta) VerifyMAC(key []byte) error {
	if m.MAC == "" {
		if IsEncryptedMethod(m.EncryptMethod) {
			return errors.New("traffic meta has no authentication tag; recapture is required")
		}
		return errors.New("traffic meta has no authentication tag")
	}
	expected, err := hex.DecodeString(m.MAC)
	if err != nil || len(expected) != sha256.Size {
		return errors.New("traffic meta authentication tag is invalid")
	}
	got, err := m.computeMAC(key)
	if err != nil {
		return err
	}
	if !hmac.Equal(expected, got) {
		return errors.New("traffic meta authentication failed")
	}
	return nil
}

func (m *Meta) computeMAC(key []byte) ([]byte, error) {
	macKey, err := deriveTrafficKey(key, trafficMACInfo)
	if err != nil {
		return nil, err
	}
	payload := *m
	payload.MAC = ""
	b, err := json.Marshal(&payload)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	h := hmac.New(sha256.New, macKey)
	_, _ = h.Write(b)
	return h.Sum(nil), nil
}

// IndexTrafficFiles builds the authenticated name-to-size list used while reading.
// It does not list the storage. A nil or empty input is an empty list.
func IndexTrafficFiles(files []FileInfo) (map[string]int64, error) {
	indexed := make(map[string]int64, len(files))
	for _, f := range files {
		if f.Name == "" {
			return nil, errors.New("traffic meta contains an empty file name")
		}
		if _, ok := indexed[f.Name]; ok {
			return nil, errors.Errorf("traffic meta lists %s more than once", f.Name)
		}
		indexed[f.Name] = f.Size
	}
	return indexed, nil
}

func PreCheckMeta(externalStorage storeapi.Storage) error {
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	exists, err := externalStorage.FileExists(ctx, metaFile)
	if err != nil {
		return errors.Wrapf(err, "check meta file failed")
	}
	if exists {
		return errors.Errorf("file %s already exists, please remove it before capture", metaFile)
	}
	// Failed captures leave no meta. Their traffic must not be mixed into a
	// later capture, especially when unkeyed replay has no authenticated list.
	return externalStorage.WalkDir(ctx, &storeapi.WalkOption{ObjPrefix: fileNamePrefix}, func(name string, _ int64) error {
		if strings.HasPrefix(name, fileNamePrefix) {
			return errors.Errorf("traffic file %s already exists, please use an empty output directory", name)
		}
		return nil
	})
}
