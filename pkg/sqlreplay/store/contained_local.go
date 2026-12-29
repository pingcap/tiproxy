// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"bufio"
	"context"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/objstore/objectio"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tiproxy/lib/util/errors"
)

const localFilePerm os.FileMode = 0o644

// containedLocalStorage opens local traffic files through a directory handle.
// Child names cannot escape that directory, including through symbolic links.
// The handle is opened per operation so a replaced directory at the same path
// remains usable, matching the previous local storage lifetime.
type containedLocalStorage struct {
	base string
}

var (
	_ storeapi.Storage         = (*containedLocalStorage)(nil)
	_ storeapi.FeatureProvider = (*containedLocalStorage)(nil)
)

func newContainedLocalStorage(local *objstore.LocalStorage) (*containedLocalStorage, error) {
	root, err := os.OpenRoot(local.Base())
	if err != nil {
		return nil, errors.WithStack(err)
	}
	_ = root.Close()
	return &containedLocalStorage{base: local.Base()}, nil
}

func (s *containedLocalStorage) openRoot() (*os.Root, error) {
	root, err := os.OpenRoot(s.base)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return root, nil
}

// Base returns the local directory this storage is bound to.
func (s *containedLocalStorage) Base() string {
	return s.base
}

func (s *containedLocalStorage) Features() storeapi.Features {
	return storeapi.FeatureSupportsStartAfter
}

func (s *containedLocalStorage) URI() string {
	return objstore.LocalURIPrefix + s.base
}

func (s *containedLocalStorage) Close() {}

func (s *containedLocalStorage) Open(_ context.Context, name string, o *storeapi.ReaderOption) (objectio.Reader, error) {
	root, err := s.openRoot()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := root.Open(name)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, errors.WithStack(err)
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, errors.Errorf("traffic file %s is not a regular file", name)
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

func (s *containedLocalStorage) ReadFile(_ context.Context, name string) ([]byte, error) {
	root, err := s.openRoot()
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

func (s *containedLocalStorage) FileExists(_ context.Context, name string) (bool, error) {
	root, err := s.openRoot()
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

func (s *containedLocalStorage) WriteFile(_ context.Context, name string, data []byte) error {
	root, err := s.openRoot()
	if err != nil {
		return err
	}
	defer root.Close()
	if err := mkdirParent(root, name); err != nil {
		return err
	}
	tmp := name + ".tmp." + uuid.NewString()
	if err := root.WriteFile(tmp, data, localFilePerm); err != nil {
		return errors.WithStack(err)
	}
	if err := root.Rename(tmp, name); err != nil {
		_ = root.Remove(tmp)
		return errors.WithStack(err)
	}
	return nil
}

func (s *containedLocalStorage) Create(_ context.Context, name string, option *storeapi.WriterOption) (objectio.Writer, error) {
	root, err := s.openRoot()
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

func (s *containedLocalStorage) DeleteFile(_ context.Context, name string) error {
	root, err := s.openRoot()
	if err != nil {
		return err
	}
	defer root.Close()
	err = root.Remove(name)
	if err != nil && !os.IsNotExist(err) {
		return errors.WithStack(err)
	}
	return nil
}

func (s *containedLocalStorage) DeleteFiles(ctx context.Context, names []string) error {
	for _, name := range names {
		if err := s.DeleteFile(ctx, name); err != nil {
			return err
		}
	}
	return nil
}

func (s *containedLocalStorage) Rename(_ context.Context, oldFileName, newFileName string) error {
	root, err := s.openRoot()
	if err != nil {
		return err
	}
	defer root.Close()
	if err := mkdirParent(root, newFileName); err != nil {
		return err
	}
	return errors.WithStack(root.Rename(oldFileName, newFileName))
}

func (s *containedLocalStorage) PresignFile(_ context.Context, fileName string, _ time.Duration) (string, error) {
	_, fileNameOnly := filepath.Split(fileName)
	return fileNameOnly, nil
}

func (s *containedLocalStorage) WalkDir(ctx context.Context, opt *storeapi.WalkOption, fn func(string, int64) error) error {
	if opt == nil {
		opt = &storeapi.WalkOption{}
	}
	start := "."
	if opt.SubDir != "" {
		start = opt.SubDir
	}
	root, err := s.openRoot()
	if err != nil {
		return err
	}
	defer root.Close()
	return fs.WalkDir(root.FS(), start, func(p string, d fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if os.IsNotExist(err) && !opt.IncludeTombstone {
				return nil
			}
			return err
		}
		if d == nil {
			return nil
		}
		rel := p
		if start != "." {
			rel = path.Join(opt.SubDir, strings.TrimPrefix(p, start))
			if p == start {
				rel = opt.SubDir
			}
		}
		if p == start && d.IsDir() {
			return nil
		}
		if d.IsDir() {
			if opt.SkipSubDir {
				return fs.SkipDir
			}
			if shouldSkipContainedSubtree(rel, opt.StartAfter) {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasPrefix(rel, opt.ObjPrefix) {
			return nil
		}
		if opt.StartAfter != "" && filepath.ToSlash(rel) <= filepath.ToSlash(opt.StartAfter) {
			return nil
		}
		info, statErr := d.Info()
		if statErr != nil {
			return fn(rel, 0)
		}
		if !info.Mode().IsRegular() {
			// Skip links and other non-regular children. Root.Open would refuse
			// a link that leaves the directory, and replay only reads regular files.
			if info.Mode()&os.ModeSymlink != 0 {
				target, statErr := root.Stat(rel)
				if statErr != nil || !target.Mode().IsRegular() {
					return nil
				}
				return fn(rel, target.Size())
			}
			return nil
		}
		return fn(rel, info.Size())
	})
}

func mkdirParent(root *os.Root, name string) error {
	dir := path.Dir(filepath.ToSlash(name))
	if dir == "." || dir == "" {
		return nil
	}
	return errors.WithStack(root.MkdirAll(dir, 0o750))
}

func shouldSkipContainedSubtree(dir, startAfter string) bool {
	if startAfter == "" {
		return false
	}
	dir = filepath.ToSlash(dir)
	startAfter = filepath.ToSlash(startAfter)
	prefix := dir + "/"
	if strings.HasPrefix(startAfter, prefix) {
		return false
	}
	return prefix <= startAfter
}

// LocalStorageBase returns the local directory for local traffic storage.
func LocalStorageBase(storage storeapi.Storage) (string, bool) {
	type baser interface{ Base() string }
	local, ok := storage.(baser)
	if !ok {
		return "", false
	}
	return local.Base(), true
}

// IsLocalStorage reports whether storage reads a local directory.
func IsLocalStorage(storage storeapi.Storage) bool {
	_, ok := LocalStorageBase(storage)
	return ok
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
