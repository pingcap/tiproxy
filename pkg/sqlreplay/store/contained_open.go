// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"bufio"
	"context"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/objstore/objectio"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tiproxy/lib/util/errors"
)

const localFilePerm os.FileMode = 0o644

// openTrafficFile opens one traffic object. A nil allowlist keeps the storage
// reader so one-shot CLI replay can follow absolute child symlinks. A non-nil
// allowlist opens local files through a directory handle.
func openTrafficFile(ctx context.Context, storage storeapi.Storage, name string, o *storeapi.ReaderOption, allowedDirs []string) (objectio.Reader, error) {
	base, ok := localStorageBase(storage)
	if !ok || allowedDirs == nil {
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
	if !ok || allowedDirs == nil {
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
	if !ok || allowedDirs == nil {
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
	// A nil list is the one-shot CLI path. A non-nil empty list is a service
	// snapshot that allows no local traffic directory.
	if allowedDirs == nil {
		root, err := os.OpenRoot(base)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		return root, nil
	}
	if len(allowedDirs) == 0 {
		return nil, errors.New("traffic path must be an absolute path under traffic-replay.allowed-dirs")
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

// openAllowedRoot opens the matching allowlist directory and returns the job
// path relative to that directory. Allowed directories and their ancestors must
// not be writable by untrusted users: OpenRoot still resolves the allowlist
// pathname, so replacing an ancestor can retarget the handle.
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

func createTrafficFile(ctx context.Context, storage storeapi.Storage, name string, option *storeapi.WriterOption, allowedDirs []string) (objectio.Writer, error) {
	base, ok := localStorageBase(storage)
	if !ok || allowedDirs == nil {
		return storage.Create(ctx, name, option)
	}
	root, err := openJobRoot(base, allowedDirs)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	if err := mkdirParent(root, name); err != nil {
		return nil, err
	}
	f, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o666)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	buf := bufio.NewWriter(f)
	if option != nil && option.PartSize > 0 {
		buf = bufio.NewWriterSize(f, int(option.PartSize))
	}
	return &containedFileWriter{file: f, buf: buf}, nil
}

func writeTrafficFile(ctx context.Context, storage storeapi.Storage, name string, data []byte, allowedDirs []string) error {
	base, ok := localStorageBase(storage)
	if !ok || allowedDirs == nil {
		return storage.WriteFile(ctx, name, data)
	}
	root, err := openJobRoot(base, allowedDirs)
	if err != nil {
		return err
	}
	defer root.Close()
	tmp := name + ".tmp." + uuid.NewString()
	if err := root.WriteFile(tmp, data, localFilePerm); err != nil {
		if mkErr := mkdirParent(root, name); mkErr != nil {
			return mkErr
		}
		if err = root.WriteFile(tmp, data, localFilePerm); err != nil {
			return errors.WithStack(err)
		}
	}
	if err := root.Rename(tmp, name); err != nil {
		_ = root.Remove(tmp)
		return errors.WithStack(err)
	}
	return nil
}

func deleteTrafficFile(ctx context.Context, storage storeapi.Storage, name string, allowedDirs []string) error {
	base, ok := localStorageBase(storage)
	if !ok || allowedDirs == nil {
		return storage.DeleteFile(ctx, name)
	}
	root, err := openJobRoot(base, allowedDirs)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := root.Remove(name); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

// OpenLocalFile opens one local file. A nil allowlist uses the path directly.
// A non-nil allowlist opens the parent through the allowed directory handle.
func OpenLocalFile(path string, flag int, perm os.FileMode, allowedDirs []string) (*os.File, error) {
	if allowedDirs == nil {
		return os.OpenFile(path, flag, perm)
	}
	root, err := openJobRoot(filepath.Dir(path), allowedDirs)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := root.OpenFile(filepath.Base(path), flag, perm)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return f, nil
}

func mkdirParent(root *os.Root, name string) error {
	dir := path.Dir(filepath.ToSlash(name))
	if dir == "." || dir == "" {
		return nil
	}
	return errors.WithStack(root.MkdirAll(dir, 0o750))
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

type containedFileWriter struct {
	file *os.File
	buf  *bufio.Writer
}

func (w *containedFileWriter) Write(_ context.Context, p []byte) (int, error) {
	return w.buf.Write(p)
}

func (w *containedFileWriter) Close(_ context.Context) error {
	if err := w.buf.Flush(); err != nil {
		_ = w.file.Close()
		return errors.WithStack(err)
	}
	return errors.WithStack(w.file.Close())
}
