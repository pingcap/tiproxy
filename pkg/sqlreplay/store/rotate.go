// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"path"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/objstore/objectio"
	"github.com/pingcap/tidb/pkg/objstore/ossstore"
	"github.com/pingcap/tidb/pkg/objstore/s3like"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tiproxy/lib/util/errors"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/cmd"
	"github.com/pingcap/tiproxy/pkg/util/waitgroup"
	"go.uber.org/zap"
)

var _ io.WriteCloser = (*rotateWriter)(nil)

// ErrReadTraffic marks a terminal file error that replay must not ignore.
var ErrReadTraffic = errors.New("read traffic file failed")

// rotateWriter is a writer that writes to a file and rotates the file when the
// file size reaches the configured limit. It also ensures that the file name
// is unique by appending a timestamp to the file name.
//
// Problems of lumberjack:
// - It doesn't support object storage.
// - The command size can't be bigger than the file size.
// - If it's written too frequently, the previous file may be overwritten.
type rotateWriter struct {
	cfg      WriterCfg
	storage  storeapi.Storage
	lg       *zap.Logger
	writeLen int
	buf      *bytes.Buffer
	// Reserve timestamps even for failed attempts so retries cannot overwrite
	// an earlier rotation when the wall clock has not advanced.
	lastFileTime time.Time
	files        []FileInfo
	// Cleanup failure is terminal: another flush could hide a leftover object
	// from the manifest while unkeyed replay still reads it.
	cleanupErr error
}

func newRotateWriter(lg *zap.Logger, externalStorage storeapi.Storage, cfg WriterCfg) (*rotateWriter, error) {
	if cfg.FileSize == 0 {
		cfg.FileSize = fileSize
	}
	return &rotateWriter{
		cfg:     cfg,
		lg:      lg,
		storage: externalStorage,
		buf:     bytes.NewBuffer(make([]byte, 0, cfg.FileSize)),
	}, nil
}

func (w *rotateWriter) Write(data []byte) (n int, err error) {
	if w.cleanupErr != nil {
		return 0, w.cleanupErr
	}
	if len(data) == 0 {
		return 0, nil
	}
	if w.buf == nil {
		w.buf = bytes.NewBuffer(make([]byte, 0, w.cfg.FileSize))
	}
	if n, err = w.buf.Write(data); err != nil {
		return n, errors.WithStack(err)
	}
	w.writeLen += n
	if w.writeLen >= w.cfg.FileSize {
		// Normal rotation triggered by reaching FileSize. If the timestamp-based
		// file name would conflict with the last one, we prefer to keep writing
		// to the in-memory buffer and wait for a later opportunity (with a new
		// timestamp) to flush.
		err = w.flush(false)
	}
	return n, err
}

// flush writes current in-memory buffer to a new file. The file name contains
// the timestamp when the file is *closed*, which is consistent with TiDB audit
// log plugin files where the timestamp represents the end time of the file.
//
// If force is false, wait for the wall clock to pass the last reserved timestamp.
// Close forces a flush by advancing that timestamp by 1ms when necessary.
func (w *rotateWriter) flush(force bool) error {
	if w.cleanupErr != nil {
		return w.cleanupErr
	}
	if w.buf == nil || w.writeLen == 0 {
		return nil
	}
	var ext string
	if w.cfg.Compress {
		ext = fileCompressFormat
	}
	// Use timestamp in file name so that files can be efficiently located by time
	// in object storage (e.g. S3). The time format is the same as audit log
	// plugin files, but with a different prefix. The timestamp is generated
	// when the buffer is flushed to disk, which approximates the file end time.
	ts := time.Now().In(time.Local).Truncate(time.Millisecond)
	if !ts.After(w.lastFileTime) {
		if !force {
			return nil
		}
		ts = w.lastFileTime.Add(time.Millisecond)
	}
	w.lastFileTime = ts
	fileName := fmt.Sprintf("%s%s%s%s", fileNamePrefix, ts.Format(logTimeLayout), fileNameSuffix, ext)
	// plaintext -> gzip (optional) -> AES-GCM (optional) -> file.
	// Encryption is the outer layer so authentication runs before decompression.
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	fileWriter, err := createTrafficFile(ctx, w.storage, fileName, &storeapi.WriterOption{}, w.cfg.AllowedDirs)
	cancel()
	if err != nil {
		return errors.WithStack(err)
	}
	counter := &countingWriteCloser{WriteCloser: NewStorageWriter(fileWriter)}
	writer, err := newWriterWithEncryptOpts(counter, w.cfg.EncryptionMethod, w.cfg.EncryptionKey, fileName)
	if err != nil {
		_ = counter.Close()
		return w.removeIncomplete(fileName, err)
	}
	if w.cfg.Compress {
		writer = newCompressWriter(w.lg, writer)
	}
	// Keep the plaintext buffered until the file is fully closed. Encryption
	// writes its final authentication tag during Close, and a partial object
	// would make the authenticated file list disagree with the directory.
	if _, err = writer.Write(w.buf.Bytes()); err != nil {
		_ = writer.Close()
		return w.removeIncomplete(fileName, errors.WithStack(err))
	}
	if err = writer.Close(); err != nil {
		return w.removeIncomplete(fileName, errors.WithStack(err))
	}
	w.writeLen = 0
	w.buf.Reset()
	w.files = append(w.files, FileInfo{Name: fileName, Size: counter.n})
	return nil
}

func (w *rotateWriter) removeIncomplete(name string, cause error) error {
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	if err := deleteTrafficFile(ctx, w.storage, name, w.cfg.AllowedDirs); err != nil {
		w.lg.Warn("failed to remove incomplete traffic file", zap.String("file", name), zap.Error(err))
		w.cleanupErr = errors.Errorf("%w: %w", cause, errors.Wrapf(err, "remove incomplete traffic file %s failed", name))
		return w.cleanupErr
	}
	return cause
}

// WrittenFiles returns traffic files flushed so far, in write order.
func (w *rotateWriter) WrittenFiles() []FileInfo {
	if len(w.files) == 0 {
		return nil
	}
	out := make([]FileInfo, len(w.files))
	copy(out, w.files)
	return out
}

type countingWriteCloser struct {
	io.WriteCloser
	n int64
}

func (c *countingWriteCloser) Write(p []byte) (int, error) {
	n, err := c.WriteCloser.Write(p)
	c.n += int64(n)
	return n, err
}

func (w *rotateWriter) Close() error {
	// Close writes the final encryption tag. One retry covers a storage error
	// after the partial object has been removed; the plaintext is still buffered.
	if err := w.flush(true); err != nil {
		if w.cleanupErr != nil {
			return err
		}
		return w.flush(true)
	}
	return nil
}

type Reader interface {
	io.ReadCloser
	CurFile() string
}

var _ Reader = (*rotateReader)(nil)

type fileMeta struct {
	fileName string
	fileSize int64
}

type fileReader struct {
	fileName string
	reader   objectio.Reader
}

type rotateReader struct {
	cfg          ReaderCfg
	absolutePath string
	reader       io.Reader
	externalFile fileReader
	storage      storeapi.Storage
	lg           *zap.Logger
	fileCh       chan fileReader
	wg           waitgroup.WaitGroup
	cancel       context.CancelFunc
	eof          bool
	terminalErr  error
	readMu       sync.Mutex
	// openFileErr is set by openFileLoop before closing fileCh so nextReader can
	// return the real WalkDir/Open error instead of io.EOF.
	openFileErr error

	// fileMetaCache and fileMetaCacheIdx cache file metadata returned by WalkDir.
	// Up to walkBatchSize entries are cached per batch so openFileLoop can pick the
	// next file without listing the whole directory again.
	fileMetaCache    []fileMeta
	fileMetaCacheIdx int
	// expected is the authenticated file list in read order.
	// Nil means the reader does not restrict files. expectedIdx is the next file
	// that must appear; a gap means that file is missing.
	expected    []string
	expectedIdx int
	// skipped records traffic files already reported as absent from the meta list.
	// The directory scan revisits later files while choosing the next one.
	skipped map[string]struct{}
}

func newRotateReader(lg *zap.Logger, store storeapi.Storage, cfg ReaderCfg) (*rotateReader, error) {
	r := &rotateReader{
		cfg:     cfg,
		lg:      lg,
		storage: store,
		fileCh:  make(chan fileReader, 1),
	}
	r.prepareExpected()
	childCtx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	r.wg.Run(func() {
		if err := r.openFileLoop(childCtx); err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, context.Canceled) {
			r.lg.Error("open file loop failed", zap.Error(err))
		}
	}, lg)
	return r, nil
}

func (r *rotateReader) Read(data []byte) (n int, err error) {
	r.readMu.Lock()
	defer r.readMu.Unlock()
	if r.terminalErr != nil {
		return 0, r.terminalErr
	}
	defer func() {
		if err != nil && !errors.Is(err, io.EOF) {
			// File errors cannot be retried by decoding another command. Preserve
			// the cause and keep returning it instead of turning failure into EOF.
			r.terminalErr = errors.Errorf("%w: %w", ErrReadTraffic, err)
			err = r.terminalErr
		}
	}()
	if r.eof {
		r.lg.Info("rotateReader reached EOF", zap.String("file", r.absolutePath))
		return 0, io.EOF
	}
	if r.reader == nil || reflect.ValueOf(r.reader).IsNil() {
		if err := r.nextReader(); err != nil {
			return 0, err
		}
	}

	for {
		m, err := r.reader.Read(data[:])
		if err == nil {
			return m, nil
		}
		if !errors.Is(err, io.EOF) {
			// Readers other than GCS and Local FS retry internally. Retrying here requires
			// reopening the object and seeking to the last raw read offset.
			return m, errors.WithStack(err)
		}
		_ = r.closeFile()
		if err := r.nextReader(); err != nil {
			r.eof = errors.Is(err, io.EOF)
			return m, err
		}
		if m > 0 {
			return m, nil
		}
	}
}

func (r *rotateReader) CurFile() string {
	return r.absolutePath
}

func (r *rotateReader) Close() error {
	// Cancel before taking the lock so a Read waiting for the next file exits.
	// Then close file handles after that Read has stopped using them.
	r.cancel()
	r.readMu.Lock()
	defer r.readMu.Unlock()
	r.wg.Wait()
	for fr := range r.fileCh {
		if err := fr.reader.Close(); err != nil {
			r.lg.Warn("failed to close file", zap.Error(err))
		}
	}
	return r.closeFile()
}

func (r *rotateReader) closeFile() error {
	r.reader = nil
	if r.externalFile.reader != nil && !reflect.ValueOf(r.externalFile.reader).IsNil() {
		if err := r.externalFile.reader.Close(); err != nil {
			r.lg.Warn("failed to close file", zap.String("filename", r.externalFile.fileName), zap.Error(err))
			return err
		}
		r.externalFile.reader = nil
		r.externalFile.fileName = ""
	}
	return nil
}

func (r *rotateReader) openFileLoop(ctx context.Context) error {
	defer close(r.fileCh)

	var curFileTime time.Time
	var curFileName string
	for ctx.Err() == nil {
		var minFileTime time.Time
		var minFileName string
		fileNamePrefix := getFileNamePrefix(r.cfg.Format)
		startTime := time.Now()
		err := r.walkFile(ctx, curFileName,
			func(name string, size int64) (bool, error) {
				if !strings.HasPrefix(name, fileNamePrefix) {
					return false, nil
				}
				// Match against the authenticated list as files are visited.
				// A separate directory scan before replay is too slow for multi-day captures.
				if r.cfg.FileList != nil {
					expected, ok := r.cfg.FileList[name]
					if !ok {
						if _, seen := r.skipped[name]; !seen {
							if r.skipped == nil {
								r.skipped = make(map[string]struct{})
							}
							r.skipped[name] = struct{}{}
							r.lg.Warn("skip traffic file not in meta", zap.String("file", name))
						}
						return false, nil
					}
					if expected != size {
						return false, errors.Errorf("traffic file %s size %d does not match meta size %d", name, size, expected)
					}
				}
				if !filterFileByTime(name, fileNamePrefix, r.cfg.FileNameFilterTime) {
					return false, nil
				}
				fileTime := parseFileTime(name, fileNamePrefix)
				if fileTime.IsZero() {
					r.lg.Warn("traffic file name is invalid", zap.String("filename", name), zap.String("format", string(r.cfg.Format)))
					return false, nil
				}
				if !fileTime.After(curFileTime) {
					return false, nil
				}
				if minFileName == "" || fileTime.Before(minFileTime) {
					minFileTime = fileTime
					minFileName = name
					return true, nil
				}
				return false, nil
			})
		if err != nil {
			r.openFileErr = err
			return err
		}
		if minFileName == "" {
			if err := r.missingExpected("", time.Time{}); err != nil {
				r.openFileErr = err
				return err
			}
			if r.cfg.WaitOnEOF {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(10 * time.Millisecond):
				}
				continue
			}
			return io.EOF
		}
		if err := r.missingExpected(minFileName, minFileTime); err != nil {
			r.openFileErr = err
			return err
		}
		// Storage implementations handle retries and timeouts inside Open.
		fr, err := openTrafficFile(ctx, r.storage, minFileName, &storeapi.ReaderOption{}, r.cfg.AllowedDirs)
		if err != nil {
			if fr != nil {
				_ = fr.Close()
			}
			r.openFileErr = errors.WithStack(err)
			return r.openFileErr
		}
		curFileTime = minFileTime
		curFileName = minFileName
		r.lg.Info("opening next file", zap.String("file", path.Join(r.storage.URI(), minFileName)),
			zap.Duration("open_time", time.Since(startTime)),
			zap.Int("files_in_cache", len(r.fileMetaCache)-r.fileMetaCacheIdx))
		select {
		case r.fileCh <- fileReader{fileName: minFileName, reader: fr}:
		case <-ctx.Done():
			_ = fr.Close()
			return ctx.Err()
		}
	}
	return ctx.Err()
}

func (r *rotateReader) nextReader() error {
	fileReader, ok := <-r.fileCh
	if !ok {
		if r.openFileErr != nil {
			return r.openFileErr
		}
		return io.EOF
	}
	r.reader = fileReader.reader
	r.externalFile = fileReader
	r.absolutePath = path.Join(r.storage.URI(), fileReader.fileName)
	r.lg.Info("reading file", zap.String("file", r.absolutePath))
	// file -> AES-GCM (optional) -> gzip (optional) -> plaintext.
	// The decryptor returns bytes only after the whole file authenticates.
	var err error
	r.reader, err = newReaderWithEncryptOpts(r.reader, r.cfg.EncryptionMethod, r.cfg.EncryptionKey, fileReader.fileName)
	if err != nil {
		_ = r.closeFile()
		return err
	}
	if strings.HasSuffix(fileReader.fileName, fileCompressFormat) {
		if r.reader, err = newCompressReader(r.reader); err != nil {
			_ = r.closeFile()
			return err
		}
	}
	return nil
}

const walkBatchSize = 1000

var errWalkBatchEnd = errors.New("walk batch end")

// isS3LikeStorage reports whether the storage uses S3-like paginated ListObjects.
func isS3LikeStorage(s storeapi.Storage) bool {
	switch s.(type) {
	case *s3like.Storage, *ossstore.OSSStore:
		return true
	default:
		return false
	}
}

func (r *rotateReader) buildWalkOption(curfileName string) *storeapi.WalkOption {
	fileNamePrefix := getFileNamePrefix(r.cfg.Format)
	walkOpt := &storeapi.WalkOption{}
	switch r.storage.(type) {
	case *objstore.GCSStorage:
		walkOpt.ObjPrefix = fileNamePrefix
		if curfileName != "" {
			walkOpt.StartAfter = curfileName
		} else if !r.cfg.FileNameFilterTime.IsZero() {
			t := r.cfg.FileNameFilterTime.In(time.Local)
			walkOpt.StartAfter = fmt.Sprintf("%s%s", fileNamePrefix, t.Format(logTimeLayout))
		}
	case *objstore.LocalStorage:
		// Local relies on openFileLoop's fileTime filter for curfileName. Do not
		// set StartAfter to curfileName here: logTimeLayout omits ".000" for zero
		// milliseconds, so lexicographic StartAfter can skip later files incorrectly.
		if !r.cfg.FileNameFilterTime.IsZero() {
			t := r.cfg.FileNameFilterTime.In(time.Local)
			walkOpt.StartAfter = fmt.Sprintf("%s%s", fileNamePrefix, t.Format(logTimeLayout))
		}
	default:
		if !isS3LikeStorage(r.storage) {
			break
		}
		walkOpt.ObjPrefix = fileNamePrefix
		walkOpt.ListCount = walkBatchSize
		if curfileName != "" {
			walkOpt.StartAfter = curfileName
		} else if !r.cfg.FileNameFilterTime.IsZero() {
			t := r.cfg.FileNameFilterTime.In(time.Local)
			walkOpt.StartAfter = fmt.Sprintf("%s%s", fileNamePrefix, t.Format(logTimeLayout))
		}
	}
	return walkOpt
}

// walkFile walks through the files in the storage and applies the given function to each file.
// The return value of the function indicates whether this file is valid or not.
// Once the best match in a batch is found, the remaining entries in that batch are cached
// so that subsequent calls can reuse metadata without invoking WalkDir again.
func (r *rotateReader) walkFile(ctx context.Context, curfileName string, fn func(string, int64) (bool, error)) error {
	if r.fileMetaCacheIdx < len(r.fileMetaCache) {
		selectedIdx := -1
		for i := r.fileMetaCacheIdx; i < len(r.fileMetaCache); i++ {
			meta := r.fileMetaCache[i]
			valid, err := fn(meta.fileName, meta.fileSize)
			if err != nil {
				return err
			}
			if valid {
				selectedIdx = i
			}
		}
		if selectedIdx >= 0 {
			r.fileMetaCacheIdx = selectedIdx + 1
			return nil
		}
		r.fileMetaCache = r.fileMetaCache[:0]
		r.fileMetaCacheIdx = 0
	}

	walkOpt := r.buildWalkOption(curfileName)
	batch := make([]fileMeta, 0, walkBatchSize)
	selectedIdx := -1
	// Storage implementations handle retries and timeouts inside WalkDir.
	err := r.storage.WalkDir(ctx, walkOpt, func(name string, size int64) error {
		if size <= 0 && strings.HasSuffix(name, "/") {
			return nil
		}
		valid, err := fn(name, size)
		if err != nil {
			return err
		}
		// Rejected entries before the first match need no cache. Keep walking
		// until a match is found, even across a full batch of unlisted files.
		if selectedIdx < 0 && !valid {
			return nil
		}
		if valid {
			selectedIdx = len(batch)
		}
		batch = append(batch, fileMeta{fileName: name, fileSize: size})
		if len(batch) >= walkBatchSize {
			return errWalkBatchEnd
		}
		return nil
	})
	if err != nil && !errors.Is(err, errWalkBatchEnd) {
		return err
	}

	if selectedIdx+1 < len(batch) {
		if r.fileMetaCache == nil {
			r.fileMetaCache = make([]fileMeta, 0, len(batch)-selectedIdx-1)
		} else {
			r.fileMetaCache = r.fileMetaCache[:0]
		}
		r.fileMetaCache = append(r.fileMetaCache, batch[selectedIdx+1:]...)
		r.fileMetaCacheIdx = 0
	} else {
		r.fileMetaCache = r.fileMetaCache[:0]
		r.fileMetaCacheIdx = 0
	}
	return nil
}

func (r *rotateReader) prepareExpected() {
	if r.cfg.FileList == nil {
		return
	}
	prefix := getFileNamePrefix(r.cfg.Format)
	r.expected = make([]string, 0, len(r.cfg.FileList))
	for name := range r.cfg.FileList {
		r.expected = append(r.expected, name)
	}
	sort.Slice(r.expected, func(i, j int) bool {
		left := parseFileTime(r.expected[i], prefix)
		right := parseFileTime(r.expected[j], prefix)
		if left.Equal(right) {
			return r.expected[i] < r.expected[j]
		}
		return left.Before(right)
	})
}

// missingExpected reports a listed file that should already have been read.
// opened is the file about to be read. An empty opened checks the files still left.
func (r *rotateReader) missingExpected(opened string, openedTime time.Time) error {
	if r.expected == nil {
		return nil
	}
	prefix := getFileNamePrefix(r.cfg.Format)
	for r.expectedIdx < len(r.expected) {
		name := r.expected[r.expectedIdx]
		fileTime := parseFileTime(name, prefix)
		if fileTime.IsZero() || !filterFileByTime(name, prefix, r.cfg.FileNameFilterTime) {
			r.expectedIdx++
			continue
		}
		if opened != "" && name == opened {
			r.expectedIdx++
			return nil
		}
		if opened != "" && !fileTime.Before(openedTime) {
			return nil
		}
		return errors.Errorf("traffic file %s from meta is missing", name)
	}
	return nil
}

func getFileNamePrefix(format cmd.TrafficFormat) string {
	if format.IsAuditLogFormat() {
		return auditFileNamePrefix
	}
	return fileNamePrefix
}

// Parse the file name to get the file timestamp.
// filename pattern: tidb-audit-2025-09-10T17-01-56.073.log
func parseFileTime(name, fileNamePrefix string) time.Time {
	if !strings.HasPrefix(name, fileNamePrefix) {
		return time.Time{}
	}
	startIdx := len(fileNamePrefix)
	if len(name) <= startIdx+len(fileNameSuffix) {
		return time.Time{}
	}
	endIdx := len(name)
	if strings.HasSuffix(name, fileCompressFormat) {
		endIdx -= len(fileCompressFormat)
	}
	if !strings.HasSuffix(name[:endIdx], fileNameSuffix) {
		return time.Time{}
	}
	endIdx -= len(fileNameSuffix)
	// The `TimeZone` part is not included in the audit log file name, so we use the `time.Local` here.
	// It's always possible to workaround it by adjusting the commandStartTime, so just using `time.Local`
	// here is acceptable. Using the timezone from `commandStartTime` is another option, but it's a bit tricky.
	ts, err := time.ParseInLocation(logTimeLayout, name[startIdx:endIdx], time.Local)
	if err != nil {
		return time.Time{}
	}
	return ts
}

func filterFileByTime(name, fileNamePrefix string, fileNameFilterTime time.Time) bool {
	fileTime := parseFileTime(name, fileNamePrefix)
	if fileTime.IsZero() {
		return false
	}
	// Be careful that the log file name doesn't contain timezone info.
	// We assume the log file time is the Local time. But anyway we could workaround it by
	// adjusting the commandStartTime.
	return fileTime.After(fileNameFilterTime)
}
