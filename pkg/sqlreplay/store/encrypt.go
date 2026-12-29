// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/pingcap/tiproxy/lib/util/errors"
	"github.com/pingcap/tiproxy/lib/util/security"
)

const (
	EncryptPlain = "plaintext"
	// EncryptAes is the existing capture config value. It writes AES-256-GCM.
	// The previous unauthenticated CTR file layout is not written or read.
	EncryptAes    = "aes256-ctr"
	EncryptAesGCM = "aes256-gcm"

	encryptMagic      = "TIPXENC1"
	gcmNoncePrefixLen = 8
	gcmChunkSize      = 64 << 10
	chunkFlagFinal    = 0x01

	trafficEncInfo = "tiproxy traffic file enc v1"
	trafficMACInfo = "tiproxy traffic meta mac v1"
)

// IsEncryptedMethod reports whether method selects authenticated AES-256-GCM.
func IsEncryptedMethod(method string) bool {
	return CanonicalEncryptMethod(method) == EncryptAesGCM
}

// CanonicalEncryptMethod maps the capture config values aes256-ctr and aes256-gcm
// to aes256-gcm. Both write the same GCM layout; aes256-ctr does not select the old file format.
// Plaintext and empty both become empty.
func CanonicalEncryptMethod(method string) string {
	method = strings.ToLower(strings.TrimSpace(method))
	switch method {
	case "", EncryptPlain:
		return ""
	case EncryptAes, EncryptAesGCM:
		return EncryptAesGCM
	default:
		return method
	}
}

func deriveTrafficKey(master []byte, info string) ([]byte, error) {
	if len(master) != 32 {
		return nil, errors.Errorf("invalid aes-256 key length: %d, expecting 32", len(master))
	}
	key, err := hkdf.Key(sha256.New, master, []byte("tiproxy-traffic-v1"), info, 32)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return key, nil
}

func newWriterWithEncryptOpts(writer io.WriteCloser, encryptionMethod string, encryptionKey []byte, fileName string) (io.WriteCloser, error) {
	switch CanonicalEncryptMethod(encryptionMethod) {
	case "":
		return writer, nil
	case EncryptAesGCM:
		return newAESGCMWriter(writer, encryptionKey, fileName)
	default:
		return nil, fmt.Errorf("unsupported encrypt method: %s", encryptionMethod)
	}
}

func newReaderWithEncryptOpts(reader io.Reader, encryptionMethod string, encryptionKey []byte, fileName string) (io.Reader, error) {
	switch CanonicalEncryptMethod(encryptionMethod) {
	case "":
		return reader, nil
	case EncryptAesGCM:
		plain, err := decryptAESGCM(reader, encryptionKey, fileName)
		if err != nil {
			return nil, err
		}
		return bytes.NewReader(plain), nil
	default:
		return nil, fmt.Errorf("unsupported encrypt method: %s", encryptionMethod)
	}
}

type aesGCMWriter struct {
	dst         io.WriteCloser
	aead        cipher.AEAD
	noncePrefix []byte
	fileName    string
	buf         []byte
	counter     uint32
	headerWrote bool
	closed      bool
	failed      error
}

func newAESGCMWriter(dst io.WriteCloser, key []byte, fileName string) (*aesGCMWriter, error) {
	encKey, err := deriveTrafficKey(key, trafficEncInfo)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(encKey)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	prefix := make([]byte, gcmNoncePrefixLen)
	if _, err := io.ReadFull(rand.Reader, prefix); err != nil {
		return nil, errors.WithStack(err)
	}
	return &aesGCMWriter{
		dst:         dst,
		aead:        aead,
		noncePrefix: prefix,
		fileName:    fileName,
		buf:         make([]byte, 0, gcmChunkSize),
	}, nil
}

func (w *aesGCMWriter) Write(p []byte) (int, error) {
	if w.closed || w.failed != nil {
		return 0, errors.New("write to closed traffic encrypt writer")
	}
	total := 0
	for len(p) > 0 {
		space := gcmChunkSize - len(w.buf)
		n := min(space, len(p))
		w.buf = append(w.buf, p[:n]...)
		p = p[n:]
		total += n
		if len(w.buf) == gcmChunkSize {
			if err := w.flushChunk(0); err != nil {
				return total, err
			}
		}
	}
	return total, nil
}

func (w *aesGCMWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	// A compressor can report a write failure only during Close. Preserve that
	// failure even when closing the underlying storage succeeds.
	err := w.failed
	if err == nil {
		// The final chunk authenticates the end of the file, including an empty file.
		err = w.flushChunk(chunkFlagFinal)
	}
	if cerr := w.dst.Close(); err == nil {
		err = cerr
	}
	return err
}

func (w *aesGCMWriter) flushChunk(flags byte) error {
	if w.failed != nil {
		return w.failed
	}
	if !w.headerWrote {
		hdr := make([]byte, 0, len(encryptMagic)+len(w.noncePrefix))
		hdr = append(hdr, encryptMagic...)
		hdr = append(hdr, w.noncePrefix...)
		if _, err := w.dst.Write(hdr); err != nil {
			w.failed = errors.WithStack(err)
			return w.failed
		}
		w.headerWrote = true
	}
	if w.counter == ^uint32(0) {
		w.failed = errors.New("too many encrypted traffic chunks")
		return w.failed
	}
	nonce := make([]byte, 12)
	copy(nonce[:gcmNoncePrefixLen], w.noncePrefix)
	binary.BigEndian.PutUint32(nonce[gcmNoncePrefixLen:], w.counter)
	aad := chunkAAD(w.fileName, w.counter, flags, uint32(len(w.buf)))
	sealed := w.aead.Seal(nil, nonce, w.buf, aad)
	var frame [5]byte
	frame[0] = flags
	binary.BigEndian.PutUint32(frame[1:], uint32(len(w.buf)))
	if _, err := w.dst.Write(frame[:]); err != nil {
		w.failed = errors.WithStack(err)
		return w.failed
	}
	if _, err := w.dst.Write(sealed); err != nil {
		w.failed = errors.WithStack(err)
		return w.failed
	}
	w.counter++
	w.buf = w.buf[:0]
	return nil
}

func chunkAAD(fileName string, counter uint32, flags byte, plainLen uint32) []byte {
	aad := make([]byte, 0, len(encryptMagic)+1+4+4+len(fileName))
	aad = append(aad, encryptMagic...)
	aad = append(aad, flags)
	aad = binary.BigEndian.AppendUint32(aad, counter)
	aad = binary.BigEndian.AppendUint32(aad, plainLen)
	aad = append(aad, fileName...)
	return aad
}

// decryptAESGCM authenticates every chunk before returning plaintext.
// A truncated, reordered, or modified file returns an error and no bytes.
// Only the TIPXENC1 layout is accepted. Older AES-256-CTR files fail this check
// and are not decoded.
func decryptAESGCM(reader io.Reader, key []byte, fileName string) ([]byte, error) {
	encKey, err := deriveTrafficKey(key, trafficEncInfo)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(encKey)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	header := make([]byte, len(encryptMagic)+gcmNoncePrefixLen)
	if _, err := io.ReadFull(reader, header); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, errors.New("traffic file is not authenticated AES-256-GCM")
		}
		return nil, errors.WithStack(err)
	}
	if string(header[:len(encryptMagic)]) != encryptMagic {
		return nil, errors.New("traffic file is not authenticated AES-256-GCM")
	}
	prefix := header[len(encryptMagic):]
	var plain []byte
	var counter uint32
	sawFinal := false
	for {
		var frame [5]byte
		if _, err := io.ReadFull(reader, frame[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return nil, errors.WithStack(err)
		}
		flags := frame[0]
		n := binary.BigEndian.Uint32(frame[1:])
		if n > uint32(gcmChunkSize) {
			return nil, errors.New("encrypted traffic chunk is too large")
		}
		sealed := make([]byte, int(n)+aead.Overhead())
		if _, err := io.ReadFull(reader, sealed); err != nil {
			return nil, errors.New("truncated encrypted traffic file")
		}
		nonce := make([]byte, 12)
		copy(nonce[:gcmNoncePrefixLen], prefix)
		binary.BigEndian.PutUint32(nonce[gcmNoncePrefixLen:], counter)
		pt, err := aead.Open(nil, nonce, sealed, chunkAAD(fileName, counter, flags, n))
		if err != nil || flags&^byte(chunkFlagFinal) != 0 {
			return nil, errors.New("encrypted traffic authentication failed")
		}
		if flags&chunkFlagFinal == 0 && n != uint32(gcmChunkSize) {
			return nil, errors.New("encrypted traffic authentication failed")
		}
		plain = append(plain, pt...)
		counter++
		if flags&chunkFlagFinal != 0 {
			sawFinal = true
			break
		}
	}
	if !sawFinal {
		return nil, errors.New("encrypted traffic file is missing the final authentication tag")
	}
	var extra [1]byte
	if _, err := io.ReadFull(reader, extra[:]); err == nil {
		return nil, errors.New("encrypted traffic file has trailing data")
	} else if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, errors.WithStack(err)
	}
	return plain, nil
}

func LoadEncryptionKey(encryptionMethod, keyFile string) ([]byte, error) {
	switch CanonicalEncryptMethod(encryptionMethod) {
	case "":
		// A configured key authenticates meta even when the capture itself is plaintext.
		if keyFile == "" {
			return nil, nil
		}
		return ReadEncryptionKeyFile(keyFile)
	case EncryptAesGCM:
		return ReadEncryptionKeyFile(keyFile)
	default:
		return nil, fmt.Errorf("unsupported encrypt method: %s", encryptionMethod)
	}
}

func ReadEncryptionKeyFile(filename string) ([]byte, error) {
	if len(filename) == 0 {
		return nil, errors.New("security.encryption-key-path is not set")
	}
	key, err := security.ReadOwnerOnlyFile(filename)
	if err != nil {
		return nil, err
	}
	if len(key) < 32 {
		return nil, errors.Errorf("invalid aes-256 key length: %d, expecting 32", len(key))
	}
	// Copy so the rest of the file, including a trailing newline, is not retained.
	out := make([]byte, 32)
	copy(out, key[:32])
	return out, nil
}

// FindEncryptionKey returns the current or previous key that authenticates meta.
// A missing previous key file is skipped so a retired path does not block later keys.
func FindEncryptionKey(meta Meta, keyFile string, previousKeyFiles []string) ([]byte, error) {
	if keyFile == "" {
		return nil, errors.New("security.encryption-key-path is not set")
	}
	var lastErr error
	var missingErr error
	for i, path := range append([]string{keyFile}, previousKeyFiles...) {
		if path == "" {
			continue
		}
		key, err := ReadEncryptionKeyFile(path)
		if err != nil {
			if i > 0 && errors.Is(err, os.ErrNotExist) {
				missingErr = err
				continue
			}
			return nil, err
		}
		if err := meta.VerifyMAC(key); err != nil {
			lastErr = err
			continue
		}
		return key, nil
	}
	if missingErr != nil {
		return nil, missingErr
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, errors.New("traffic meta authentication failed")
}
