// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	s3v2 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/tidb/pkg/objstore/objectio"
	"github.com/pingcap/tidb/pkg/objstore/s3store"
	s3mock "github.com/pingcap/tidb/pkg/objstore/s3store/mock"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tiproxy/lib/util/logger"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/cmd"
	"github.com/pingcap/tiproxy/pkg/util/waitgroup"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

func TestFileRotation(t *testing.T) {
	tmpDir := t.TempDir()
	storage, err := NewStorage(tmpDir)
	require.NoError(t, err)
	defer storage.Close()
	writer, err := newRotateWriter(zap.NewNop(), storage, WriterCfg{
		Dir:      tmpDir,
		FileSize: 1000,
	})
	require.NoError(t, err)
	data := make([]byte, 100)
	for range 25 {
		n, err := writer.Write(data)
		require.NoError(t, err)
		require.Equal(t, len(data), n)
		time.Sleep(time.Millisecond)
	}
	require.NoError(t, writer.Close())
	require.Equal(t, 3, countTrafficFiles(t, tmpDir))
}

func listFiles(t *testing.T, dir string) []string {
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(files))
	for _, f := range files {
		names = append(names, f.Name())
	}
	return names
}

func requireWrittenSizes(t *testing.T, dir string, files []FileInfo) {
	t.Helper()
	for _, f := range files {
		st, err := os.Stat(filepath.Join(dir, f.Name))
		require.NoError(t, err)
		require.Equal(t, f.Size, st.Size(), f.Name)
	}
}

func countTrafficFiles(t *testing.T, dir string) int {
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	count := 0
	for _, f := range files {
		if strings.HasPrefix(f.Name(), "traffic") {
			count++
		}
	}
	return count
}

func TestCompress(t *testing.T) {
	tests := []struct {
		compress bool
		ext      string
	}{
		{
			compress: true,
			ext:      fileCompressFormat,
		},
		{
			compress: false,
			ext:      fileNameSuffix,
		},
	}

	tmpDir := t.TempDir()
	storage, err := NewStorage(tmpDir)
	require.NoError(t, err)
	defer storage.Close()
	for i, test := range tests {
		writer, err := newRotateWriter(zap.NewNop(), storage, WriterCfg{
			Dir:      tmpDir,
			Compress: test.compress,
		})
		require.NoError(t, err, "case %d", i)
		n, err := writer.Write([]byte("test"))
		require.NoError(t, err, "case %d", i)
		require.Equal(t, 4, n, "case %d", i)
		require.NoError(t, writer.Close(), "case %d", i)
		files := listFiles(t, tmpDir)
		require.Len(t, files, 1, "case %d", i)
		require.True(t, strings.HasSuffix(files[0], test.ext), "case %d", i)
		require.NoError(t, os.Remove(filepath.Join(tmpDir, files[0])), "case %d", i)
	}
}

func TestParseFileTime(t *testing.T) {
	tests := []struct {
		fileName string
		fileTime time.Time
	}{
		{"tidb-audit-2025-09-10T17-01-56.073.log", mustParseTime("2025-09-10T17-01-56.073")},
		{"tidb-audit-2025-09-10T17-01-56.172.log.gz", mustParseTime("2025-09-10T17-01-56.172")},
		{"tidb-audit-2025-09-10T17-01-56.log.gz", mustParseTime("2025-09-10T17-01-56.000")},
		{"traffic-2025-09-10T17-01-56.172.log", time.Time{}},
		{"traffic-2025-09-10T17-01-56.172.log.gz", time.Time{}},
		{"tidb-audit-.log", time.Time{}},
		{"tidb-audit-.log.gz", time.Time{}},
		{"tidb-audit.log", time.Time{}},
		{"tidb-audit-100.gz", time.Time{}},
		{"test", time.Time{}},
		{"tidb-audit.log.gz", time.Time{}},
	}

	for i, test := range tests {
		ts := parseFileTime(test.fileName, auditFileNamePrefix)
		if test.fileTime.IsZero() {
			require.True(t, ts.IsZero(), "case %d", i)
		} else {
			require.True(t, ts.Equal(test.fileTime), "case %d: expected %v, got %v", i, test.fileTime, ts)
		}
	}
}

func mustParseTime(s string) time.Time {
	t, err := time.ParseInLocation(logTimeLayout, s, time.Local)
	if err != nil {
		panic(err)
	}
	return t
}

func TestIterateFiles(t *testing.T) {
	tests := []struct {
		format    cmd.TrafficFormat
		fileNames []string
		order     []string
	}{
		{
			fileNames: []string{},
			order:     []string{},
		},
		{
			fileNames: []string{
				"traffic-2025-09-10T17-01-56.073.log.gz",
			},
			order: []string{
				"traffic-2025-09-10T17-01-56.073.log.gz",
			},
		},
		{
			fileNames: []string{
				"traffic-2025-09-10T17-01-56.172.log.gz",
				"traffic-2025-09-10T17-01-56.073.log.gz",
			},
			order: []string{
				"traffic-2025-09-10T17-01-56.073.log.gz",
				"traffic-2025-09-10T17-01-56.172.log.gz",
			},
		},
		{
			fileNames: []string{
				"traffic-2025-09-10T17-01-56.073.log",
				"traffic-2025-09-10T17-01-56.172.log",
			},
			order: []string{
				"traffic-2025-09-10T17-01-56.073.log",
				"traffic-2025-09-10T17-01-56.172.log",
			},
		},
		{
			fileNames: []string{
				"traffic-2025-09-10T17-01-56.073.log.gz",
				"traffic-2025-09-10T17-01-56.172.log.gz",
				"traffic.log",
				"meta",
				"dir",
			},
			order: []string{
				"traffic-2025-09-10T17-01-56.073.log.gz",
				"traffic-2025-09-10T17-01-56.172.log.gz",
			},
		},
		{
			format: cmd.FormatAuditLogPlugin,
			fileNames: []string{
				"tidb-audit-2025-09-10T17-01-56.073.log",
			},
			order: []string{
				"tidb-audit-2025-09-10T17-01-56.073.log",
			},
		},
		{
			format: cmd.FormatAuditLogPlugin,
			fileNames: []string{
				"tidb-audit-2025-09-10T17-01-56.172.log",
				"tidb-audit-2025-09-10T17-01-56.073.log",
				"tidb-audit-2025-09-10T17-01-55.976.log",
			},
			order: []string{
				"tidb-audit-2025-09-10T17-01-55.976.log",
				"tidb-audit-2025-09-10T17-01-56.073.log",
				"tidb-audit-2025-09-10T17-01-56.172.log",
			},
		},
		{
			format: cmd.FormatAuditLogPlugin,
			fileNames: []string{
				"tidb-audit.log",
				"tidb-audit-2025-09-10T17-01-55.976.log",
			},
			order: []string{
				"tidb-audit-2025-09-10T17-01-55.976.log",
			},
		},
	}

	dir := t.TempDir()
	storage, err := NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	lg, _ := logger.CreateLoggerForTest(t)
	for i, test := range tests {
		require.NoError(t, os.RemoveAll(dir), "case %d", i)
		require.NoError(t, os.MkdirAll(dir, 0777), "case %d", i)
		for _, name := range test.fileNames {
			if name == "dir" {
				require.NoError(t, os.MkdirAll(filepath.Join(dir, name), 0777), "case %d", i)
				break
			}
			f, err := os.Create(filepath.Join(dir, name))
			require.NoError(t, err, "case %d", i)
			if strings.HasSuffix(name, ".gz") {
				w := gzip.NewWriter(f)
				_, err := w.Write([]byte{})
				require.NoError(t, err)
				require.NoError(t, w.Close())
			}
			require.NoError(t, f.Close())
		}
		l, err := newRotateReader(lg, storage, ReaderCfg{Dir: dir, Format: test.format})
		require.NoError(t, err)
		fileOrder := make([]string, 0, len(test.order))
		for {
			if err := l.nextReader(); err != nil {
				require.True(t, errors.Is(err, io.EOF))
				break
			}
			fileOrder = append(fileOrder, l.externalFile.fileName)
		}
		require.Equal(t, test.order, fileOrder)
	}
}

func TestWaitOnEOF(t *testing.T) {
	dir := t.TempDir()
	storage, err := NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	l, err := newRotateReader(zap.NewNop(), storage, ReaderCfg{Dir: dir, Format: cmd.FormatAuditLogPlugin, WaitOnEOF: true})
	require.NoError(t, err)

	// Read next file when no available files.
	fileName := "tidb-audit-2025-09-10T17-01-56.073.log"
	fileCh := make(chan string)
	var wg waitgroup.WaitGroup
	wg.Run(func() {
		if err := l.nextReader(); err != nil {
			require.True(t, errors.Is(err, io.EOF))
		} else {
			fileCh <- l.externalFile.fileName
		}
	}, nil)

	// Wait for a while and then create the file.
	time.Sleep(200 * time.Millisecond)
	require.NoError(t, os.WriteFile(filepath.Join(dir, fileName), []byte{}, 0666))
	require.Equal(t, fileName, <-fileCh)
	require.NoError(t, l.Close())
	wg.Wait()
}

func TestReadGZip(t *testing.T) {
	tmpDir := t.TempDir()
	storage, err := NewStorage(tmpDir)
	require.NoError(t, err)
	defer storage.Close()
	for _, compress := range []bool{true, false} {
		require.NoError(t, os.RemoveAll(tmpDir))
		require.NoError(t, os.MkdirAll(tmpDir, 0777))

		writer, err := newRotateWriter(zap.NewNop(), storage, WriterCfg{
			Dir:      tmpDir,
			FileSize: 1000,
			Compress: compress,
		})
		require.NoError(t, err)
		data := make([]byte, 100)
		for range 12 {
			n, err := writer.Write(data)
			require.NoError(t, err)
			require.Equal(t, len(data), n)
		}
		require.NoError(t, writer.Close())
		files := listFiles(t, tmpDir)
		for _, f := range files {
			require.True(t, strings.HasPrefix(f, fileNamePrefix))
			if compress {
				require.True(t, strings.HasSuffix(f, fileCompressFormat))
			} else {
				require.True(t, strings.HasSuffix(f, fileNameSuffix))
			}
		}

		lg, _ := logger.CreateLoggerForTest(t)
		l, err := newRotateReader(lg, storage, ReaderCfg{Dir: tmpDir})
		require.NoError(t, err)
		for range 12 {
			data = make([]byte, 100)
			_, err := io.ReadFull(l, data)
			require.NoError(t, err)
			for j := range 100 {
				require.Equal(t, byte(0), data[j])
			}
		}
		data = make([]byte, 1)
		_, err = l.Read(data)
		require.True(t, errors.Is(err, io.EOF))
		l.Close()
	}
}

func TestCompressAndEncrypt(t *testing.T) {
	tmpDir := t.TempDir()
	storage, err := NewStorage(tmpDir)
	require.NoError(t, err)
	defer storage.Close()
	key := genAesKey()

	// write with compression and encryption
	writer, err := newRotateWriter(zap.NewNop(), storage, WriterCfg{
		Dir:              tmpDir,
		FileSize:         1,
		Compress:         true,
		EncryptionMethod: EncryptAes,
		EncryptionKey:    key,
	})
	require.NoError(t, err)
	// write into 2 files
	for range 2 {
		_, err = writer.Write([]byte("test"))
		require.NoError(t, err)
	}
	require.NoError(t, writer.Close())

	// Compression is inside encryption, so the stored bytes are not gzip.
	files := listFiles(t, tmpDir)
	require.Len(t, files, 2)
	requireWrittenSizes(t, tmpDir, writer.WrittenFiles())
	for _, name := range files {
		require.True(t, strings.HasPrefix(name, fileNamePrefix))
		require.True(t, strings.HasSuffix(name, fileCompressFormat))
		file, err := os.Open(filepath.Join(tmpDir, name))
		require.NoError(t, err)
		_, err = gzip.NewReader(file)
		require.Error(t, err)
		require.NoError(t, file.Close())
	}

	// rotateReader is able to read the file
	reader, err := newRotateReader(zap.NewNop(), storage, ReaderCfg{
		Dir:              tmpDir,
		EncryptionMethod: EncryptAes,
		EncryptionKey:    key,
	})
	require.NoError(t, err)
	data := make([]byte, 1000)
	n, err := io.ReadFull(reader, data)
	require.ErrorContains(t, err, "EOF")
	require.Equal(t, 8, n)
	require.Equal(t, []byte("testtest"), data[:8])
	require.NoError(t, reader.Close())

	for _, name := range files {
		path := filepath.Join(tmpDir, name)
		raw, err := os.ReadFile(path)
		require.NoError(t, err)
		raw[len(raw)/2] ^= 0x01
		require.NoError(t, os.WriteFile(path, raw, 0600))
	}
	reader, err = newRotateReader(zap.NewNop(), storage, ReaderCfg{
		Dir:              tmpDir,
		EncryptionMethod: EncryptAes,
		EncryptionKey:    key,
	})
	require.NoError(t, err)
	tampered := make([]byte, 8)
	n, err = reader.Read(tampered)
	require.Error(t, err)
	require.Zero(t, n)
	require.Equal(t, make([]byte, len(tampered)), tampered)
	require.NoError(t, reader.Close())
	reader, err = newRotateReader(zap.NewNop(), storage, ReaderCfg{EncryptionMethod: "unknown"})
	require.NoError(t, err)
	_, err = reader.Read(tampered)
	require.ErrorContains(t, err, "unsupported encrypt method")
	require.NoError(t, reader.Close())
}

func TestFilterFileNameByStartTime(t *testing.T) {
	commandStartTime, err := time.ParseInLocation(logTimeLayout, "2025-09-10T17-01-56.050", time.Local)
	require.NoError(t, err)
	tests := []struct {
		fileName        string
		expectToInclude bool
	}{
		// Files after start time should be included
		{
			fileName:        "tidb-audit-2025-09-10T17-01-56.073.log",
			expectToInclude: true,
		},
		{
			fileName:        "tidb-audit-2025-09-10T17-01-56.172.log.gz",
			expectToInclude: true,
		},
		{
			fileName:        "tidb-audit-2025-09-11T10-30-00.500.log",
			expectToInclude: true,
		},
		// Files before or equal to start time should be excluded
		{
			fileName:        "tidb-audit-2025-09-10T17-01-55.073.log",
			expectToInclude: false,
		},
		{
			fileName:        "tidb-audit-2025-09-10T17-01-56.000.log",
			expectToInclude: false,
		},
		// Invalid file names should be excluded
		{
			fileName:        "tidb-audit-invalid-timestamp.log",
			expectToInclude: false,
		},
		{
			fileName:        "traffic-1.log",
			expectToInclude: false,
		},
		{
			fileName:        "tidb-audit.log",
			expectToInclude: false,
		},
		{
			fileName:        "tidb-audit-2025-13-40T25-70-70.log",
			expectToInclude: false,
		},
	}
	expectedFileOrder := []string{
		"tidb-audit-2025-09-10T17-01-56.073.log",
		"tidb-audit-2025-09-10T17-01-56.172.log.gz",
		"tidb-audit-2025-09-11T10-30-00.500.log",
	}
	for i, test := range tests {
		included := filterFileByTime(test.fileName, auditFileNamePrefix, commandStartTime)
		require.Equal(t, test.expectToInclude, included, "case %d", i)
	}

	dir := t.TempDir()
	require.NoError(t, os.RemoveAll(dir))
	require.NoError(t, os.MkdirAll(dir, 0777))
	for _, test := range tests {
		f, err := os.Create(filepath.Join(dir, test.fileName))
		require.NoError(t, err)
		if strings.HasSuffix(test.fileName, ".gz") {
			w := gzip.NewWriter(f)
			_, err := w.Write([]byte{})
			require.NoError(t, err)
			require.NoError(t, w.Close())
		}
		require.NoError(t, f.Close())
	}
	storage, err := NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	lg, _ := logger.CreateLoggerForTest(t)
	l, err := newRotateReader(lg, storage, ReaderCfg{
		Dir:                dir,
		Format:             cmd.FormatAuditLogPlugin,
		FileNameFilterTime: commandStartTime,
	})
	require.NoError(t, err)
	var fileOrder []string
	for {
		if err := l.nextReader(); err != nil {
			require.True(t, errors.Is(err, io.EOF))
			break
		}
		fileOrder = append(fileOrder, l.externalFile.fileName)
	}
	require.Equal(t, expectedFileOrder, fileOrder)
}

func TestWalkS3(t *testing.T) {
	controller := gomock.NewController(t)
	s3api := s3mock.NewMockS3API(controller)

	var files []types.Object
	// Append 1000 files
	for i := range 1000 {
		files = append(files, types.Object{
			Key:  aws.String(fmt.Sprintf("prefix/tidb-audit-2025-09-19T16-54-44.%03d.log", i)),
			Size: aws.Int64(200),
		})
	}
	for i := range 1000 {
		files = append(files, types.Object{
			Key:  aws.String(fmt.Sprintf("prefix/tidb-audit-2025-09-19T16-54-45.%03d.log", i)),
			Size: aws.Int64(200),
		})
	}

	// First request: return first 1000 files
	// Second request: from 44.999 to 45.999, return next 1000 files
	// Third request: from 45.998 to end, return 2 files
	// Fourth request: from 45.999 end, return 1 file
	s3api.EXPECT().ListObjectsV2(gomock.Any(), gomock.Any()).MaxTimes(4).DoAndReturn(
		func(ctx context.Context, req *s3v2.ListObjectsV2Input, _ ...func(*s3v2.Options)) (*s3v2.ListObjectsV2Output, error) {
			require.Equal(t, "bucket", aws.ToString(req.Bucket))
			require.Equal(t, "prefix/tidb-audit-", aws.ToString(req.Prefix))
			retFiles := files
			startAfter := aws.ToString(req.StartAfter)
			for i := range files {
				if aws.ToString(files[i].Key) >= startAfter {
					retFiles = files[i:]
					break
				}
			}
			if len(retFiles) > int(aws.ToInt32(req.MaxKeys)) {
				retFiles = retFiles[:aws.ToInt32(req.MaxKeys)]
			}

			return &s3v2.ListObjectsV2Output{
				Contents: retFiles,
			}, nil
		},
	)

	r := &rotateReader{
		cfg: ReaderCfg{
			Format:             cmd.FormatAuditLogPlugin,
			FileNameFilterTime: time.Time{},
		},
		storage: s3store.NewS3StorageForTest(s3api, &backuppb.S3{
			Bucket: "bucket",
			Prefix: "prefix/",
		}, nil),
	}
	selectedFileCount := 0
	curFilename := ""
	for {
		selected := false
		cFileName := curFilename
		err := r.walkFile(context.Background(), cFileName, func(fileName string, size int64) (bool, error) {
			require.GreaterOrEqual(t, fileName, cFileName)
			if fileName <= cFileName {
				return false, nil
			}

			curFilename = fileName
			selected = true
			return true, nil
		})
		require.NoError(t, err)

		if !selected {
			break
		}
		selectedFileCount++
	}
	// Batch caching should list S3 in pages instead of once per file.
	require.LessOrEqual(t, selectedFileCount, 5)
	require.Equal(t, "tidb-audit-2025-09-19T16-54-45.999.log", curFilename)
}

func TestFlushCloseErrorDoesNotLeavePartialFile(t *testing.T) {
	dir := t.TempDir()
	storage, err := NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	key := genAesKey()
	writer, err := newRotateWriter(zap.NewNop(), &closeFailStorage{Storage: storage}, WriterCfg{
		FileSize:         1024,
		EncryptionMethod: EncryptAesGCM,
		EncryptionKey:    key,
	})
	require.NoError(t, err)
	_, err = writer.Write([]byte("traffic"))
	require.NoError(t, err)
	// The first close fails after the final authentication tag is written.
	// Close retries once and must leave a single complete file.
	require.NoError(t, writer.Close())
	require.Equal(t, 1, countTrafficFiles(t, dir))
	requireWrittenSizes(t, dir, writer.WrittenFiles())

	reader, err := newRotateReader(zap.NewNop(), storage, ReaderCfg{
		EncryptionMethod: EncryptAesGCM,
		EncryptionKey:    key,
	})
	require.NoError(t, err)
	defer reader.Close()
	got := make([]byte, len("traffic"))
	_, err = io.ReadFull(reader, got)
	require.NoError(t, err)
	require.Equal(t, []byte("traffic"), got)
}

func TestCloseCleanupFailureIsTerminal(t *testing.T) {
	dir := t.TempDir()
	storage, err := NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	writer, err := newRotateWriter(zap.NewNop(), &deleteFailStorage{
		Storage: &closeFailStorage{Storage: storage},
	}, WriterCfg{FileSize: 1024})
	require.NoError(t, err)
	_, err = writer.Write([]byte("traffic"))
	require.NoError(t, err)
	for range 2 {
		require.ErrorContains(t, writer.Close(), "delete failed")
		require.Empty(t, writer.WrittenFiles())
		require.Equal(t, 1, countTrafficFiles(t, dir), "cleanup failure must prevent another flush")
	}
}

type deleteFailStorage struct {
	storeapi.Storage
}

func (s *deleteFailStorage) DeleteFile(context.Context, string) error {
	return errors.New("delete failed")
}

func TestCloseRetryReservesFileNames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		storage, err := NewStorage(dir)
		require.NoError(t, err)
		defer storage.Close()
		failing := &createFailStorage{Storage: storage}
		writer, err := newRotateWriter(zap.NewNop(), failing, WriterCfg{FileSize: 4})
		require.NoError(t, err)
		_, err = writer.Write([]byte("keep"))
		require.NoError(t, err)
		_, err = writer.Write([]byte("next"))
		require.NoError(t, err)
		// The wall clock stays at T. Close reserves T+1, then its retry must
		// advance past that failed attempt instead of overwriting T.
		failing.failNext = true
		require.NoError(t, writer.Close())
		files := writer.WrittenFiles()
		require.Len(t, files, 2)
		require.NotEqual(t, files[0].Name, files[1].Name)
		got, err := os.ReadFile(filepath.Join(dir, files[0].Name))
		require.NoError(t, err)
		require.Equal(t, "keep", string(got))
		got, err = os.ReadFile(filepath.Join(dir, files[1].Name))
		require.NoError(t, err)
		require.Equal(t, "next", string(got))
		requireWrittenSizes(t, dir, files)
	})
}

type createFailStorage struct {
	storeapi.Storage
	failNext bool
}

func (s *createFailStorage) Create(ctx context.Context, name string, opt *storeapi.WriterOption) (objectio.Writer, error) {
	if s.failNext {
		s.failNext = false
		return nil, errors.New("create failed")
	}
	return s.Storage.Create(ctx, name, opt)
}

type closeFailStorage struct {
	storeapi.Storage
	failed bool
}

func (s *closeFailStorage) Create(ctx context.Context, name string, opt *storeapi.WriterOption) (objectio.Writer, error) {
	w, err := s.Storage.Create(ctx, name, opt)
	if err != nil || s.failed {
		return w, err
	}
	s.failed = true
	return &errOnCloseWriter{Writer: w}, nil
}

type errOnCloseWriter struct {
	objectio.Writer
}

func (w *errOnCloseWriter) Close(ctx context.Context) error {
	_ = w.Writer.Close(ctx)
	return errors.New("close failed")
}

func TestReaderUsesMetaFileList(t *testing.T) {
	dir := t.TempDir()
	storage, err := NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	listed := "traffic-2026-12-16T12-00-00.log"
	extra := "traffic-2026-12-16T12-00-01.log"
	require.NoError(t, os.WriteFile(filepath.Join(dir, listed), []byte("keep"), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, extra), []byte("skip"), 0600))

	reader, err := newRotateReader(zap.NewNop(), storage, ReaderCfg{
		FileList: map[string]int64{listed: 4},
	})
	require.NoError(t, err)
	got := make([]byte, 4)
	_, err = io.ReadFull(reader, got)
	require.NoError(t, err)
	require.Equal(t, []byte("keep"), got)
	_, err = reader.Read(got)
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, reader.Close())

	require.NoError(t, os.WriteFile(filepath.Join(dir, listed), []byte("keep!"), 0600))
	reader, err = newRotateReader(zap.NewNop(), storage, ReaderCfg{
		FileList: map[string]int64{listed: 4},
	})
	require.NoError(t, err)
	_, err = reader.Read(got)
	require.ErrorContains(t, err, "does not match meta size")
	require.NoError(t, reader.Close())

	require.NoError(t, os.Remove(filepath.Join(dir, listed)))
	reader, err = newRotateReader(zap.NewNop(), storage, ReaderCfg{
		FileList: map[string]int64{
			listed: 4,
			extra:  4,
		},
	})
	require.NoError(t, err)
	_, err = reader.Read(got)
	require.ErrorContains(t, err, "missing")
	require.NoError(t, reader.Close())
}

func TestReaderSkipsUnlistedBatch(t *testing.T) {
	dir := t.TempDir()
	storage, err := NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	for i := range walkBatchSize {
		name := fmt.Sprintf("traffic-2026-12-15T12-00-00.%03d.log", i)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("skip"), 0600))
	}
	listed := "traffic-2026-12-16T12-00-00.log"
	require.NoError(t, os.WriteFile(filepath.Join(dir, listed), []byte("keep"), 0600))
	reader, err := newRotateReader(zap.NewNop(), storage, ReaderCfg{
		FileList: map[string]int64{listed: 4},
	})
	require.NoError(t, err)
	defer reader.Close()
	got, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, "keep", string(got))
}

func TestWaitOnEOFMissingListedFile(t *testing.T) {
	storage, err := NewStorage(t.TempDir())
	require.NoError(t, err)
	defer storage.Close()
	reader, err := newRotateReader(zap.NewNop(), storage, ReaderCfg{
		WaitOnEOF: true,
		FileList:  map[string]int64{"traffic-2026-12-16T12-00-00.log": 4},
	})
	require.NoError(t, err)
	defer reader.Close()
	result := make(chan error, 1)
	var wg waitgroup.WaitGroup
	wg.Run(func() {
		_, err := reader.Read(make([]byte, 4))
		result <- err
	}, nil)
	select {
	case err = <-result:
		require.ErrorIs(t, err, ErrReadTraffic)
		require.ErrorContains(t, err, "missing")
	case <-time.After(time.Second):
		t.Error("missing listed file was hidden by WaitOnEOF")
	}
	require.NoError(t, reader.Close())
	wg.Wait()
}

func TestBrokenFileReturnsError(t *testing.T) {
	dir := t.TempDir()
	storage, err := NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "traffic-2025-09-10T17-01-56.073.log.gz"), []byte("not gzip"), 0666))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "traffic-2025-09-10T17-01-56.172.log"), []byte("hello"), 0666))

	l, err := newRotateReader(zap.NewNop(), storage, ReaderCfg{Dir: dir})
	require.NoError(t, err)
	defer l.Close()

	data := make([]byte, 5)
	n, err := io.ReadFull(l, data)
	require.Error(t, err)
	require.Zero(t, n)
}

type hookStorage struct {
	storeapi.Storage
	walkErr error
	openErr error
}

func (s *hookStorage) WalkDir(ctx context.Context, opt *storeapi.WalkOption, fn func(string, int64) error) error {
	if s.walkErr != nil {
		return s.walkErr
	}
	return s.Storage.WalkDir(ctx, opt, fn)
}

func (s *hookStorage) Open(ctx context.Context, path string, o *storeapi.ReaderOption) (objectio.Reader, error) {
	if s.openErr != nil {
		return nil, s.openErr
	}
	return s.Storage.Open(ctx, path, o)
}

func TestWalkDirErrorNotEOF(t *testing.T) {
	dir := t.TempDir()
	storage, err := NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "traffic-2025-09-10T17-01-56.073.log"), []byte("hello"), 0666))

	listErr := fmt.Errorf("list objects failed")
	l, err := newRotateReader(zap.NewNop(), &hookStorage{Storage: storage, walkErr: listErr}, ReaderCfg{Dir: dir})
	require.NoError(t, err)
	defer l.Close()

	err = l.nextReader()
	require.ErrorIs(t, err, listErr)
}

func TestOpenErrorNotEOF(t *testing.T) {
	dir := t.TempDir()
	storage, err := NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "traffic-2025-09-10T17-01-56.073.log"), []byte("hello"), 0666))

	openErr := fmt.Errorf("open object failed")
	l, err := newRotateReader(zap.NewNop(), &hookStorage{Storage: storage, openErr: openErr}, ReaderCfg{Dir: dir})
	require.NoError(t, err)
	defer l.Close()

	err = l.nextReader()
	require.ErrorIs(t, err, openErr)
}
