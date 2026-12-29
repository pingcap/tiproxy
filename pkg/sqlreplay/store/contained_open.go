// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/objstore/objectio"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tiproxy/lib/util/errors"
)

// openTrafficFile opens one traffic object. Local files are opened through a
// directory handle so a child symlink cannot escape the job directory.
func openTrafficFile(ctx context.Context, storage storeapi.Storage, name string, o *storeapi.ReaderOption, allowedDirs []string) (objectio.Reader, error) {
	base, ok := localStorageBase(storage)
	if !ok {
		return storage.Open(ctx, name, o)
	}
	root, err := openJobRoot(base, allowedDirs)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := root.Open(name)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	pos, endPos := int64(0), int64(-1)
	if o != nil {
		if o.EndOffset != nil {
			endPos = *o.EndOffset
		}
		if o.StartOffset != nil {
			if _, err = f.Seek(*o.StartOffset, io.SeekStart); err != nil {
				_ = f.Close()
				return nil, errors.WithStack(err)
			}
			pos = *o.StartOffset
		}
	}
	return &containedFile{File: f, pos: pos, endPos: endPos}, nil
}

func readTrafficFile(ctx context.Context, storage storeapi.Storage, name string, allowedDirs []string) ([]byte, error) {
	base, ok := localStorageBase(storage)
	if !ok {
		return storage.ReadFile(ctx, name)
	}
	root, err := openJobRoot(base, allowedDirs)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	data, err := root.ReadFile(name)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return data, nil
}

func trafficFileExists(ctx context.Context, storage storeapi.Storage, name string, allowedDirs []string) (bool, error) {
	base, ok := localStorageBase(storage)
	if !ok {
		return storage.FileExists(ctx, name)
	}
	root, err := openJobRoot(base, allowedDirs)
	if err != nil {
		return false, err
	}
	defer root.Close()
	_, err = root.Stat(name)
	if err == nil {
		return true, nil
	}
	if os.IsNotExist(err) {
		return false, nil
	}
	return false, errors.WithStack(err)
}

func localStorageBase(storage storeapi.Storage) (string, bool) {
	local, ok := storage.(*objstore.LocalStorage)
	if !ok {
		return "", false
	}
	return local.Base(), true
}

func openJobRoot(base string, allowedDirs []string) (*os.Root, error) {
	if len(allowedDirs) == 0 {
		root, err := os.OpenRoot(base)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		return root, nil
	}
	allowedRoot, jobRel, err := openAllowedRoot(base, allowedDirs)
	if err != nil {
		return nil, err
	}
	defer allowedRoot.Close()
	root, err := allowedRoot.OpenRoot(jobRel)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return root, nil
}

func openAllowedRoot(jobPath string, allowedDirs []string) (*os.Root, string, error) {
	jobReal, err := realPath(jobPath)
	if err != nil {
		return nil, "", errors.WithStack(err)
	}
	bestLen := -1
	var bestAllowed string
	var bestRel string
	for _, allowed := range allowedDirs {
		allowed = strings.TrimSpace(allowed)
		if allowed == "" {
			continue
		}
		allowedReal, err := realPath(allowed)
		if err != nil {
			continue
		}
		rel, err := filepath.Rel(allowedReal, jobReal)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
			continue
		}
		if len(allowedReal) > bestLen {
			bestLen = len(allowedReal)
			bestAllowed = allowedReal
			bestRel = rel
		}
	}
	if bestLen < 0 {
		return nil, "", errors.New("traffic path must be an absolute path under traffic-replay.allowed-dirs")
	}
	root, err := os.OpenRoot(bestAllowed)
	if err != nil {
		return nil, "", errors.WithStack(err)
	}
	return root, bestRel, nil
}

func realPath(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(abs)
}

type containedFile struct {
	*os.File
	pos    int64
	endPos int64
}

func (f *containedFile) Read(p []byte) (int, error) {
	if f.endPos == -1 {
		n, err := f.File.Read(p)
		f.pos += int64(n)
		return n, err
	}
	remain := f.endPos - f.pos
	if remain <= 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > remain {
		p = p[:remain]
	}
	n, err := f.File.Read(p)
	f.pos += int64(n)
	return n, err
}

func (f *containedFile) Seek(offset int64, whence int) (int64, error) {
	n, err := f.File.Seek(offset, whence)
	if err != nil {
		return 0, errors.WithStack(err)
	}
	f.pos = n
	return n, nil
}

func (f *containedFile) GetFileSize() (int64, error) {
	stat, err := f.Stat()
	if err != nil {
		return 0, errors.WithStack(err)
	}
	return stat.Size(), nil
}
