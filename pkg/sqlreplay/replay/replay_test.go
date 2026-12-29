// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package replay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/errors"
	"github.com/pingcap/tiproxy/lib/util/logger"
	"github.com/pingcap/tiproxy/pkg/manager/id"
	"github.com/pingcap/tiproxy/pkg/proxy/backend"
	pnet "github.com/pingcap/tiproxy/pkg/proxy/net"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/cmd"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/conn"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/store"
	"github.com/siddontang/go/hack"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestManageConns(t *testing.T) {
	replay := NewReplay(zap.NewNop(), id.NewIDManager())
	defer replay.Close()

	loader := newMockChLoader()
	connCount := 0
	cfg := ReplayConfig{
		Input:     t.TempDir(),
		Username:  "u1",
		StartTime: time.Now(),
		readers:   []cmd.LineReader{loader},
		connCreator: func(connID uint64, _ uint64) conn.Conn {
			connCount++
			return &mockConn{
				connID:  connID,
				closeCh: replay.closeConnCh,
				closed:  make(chan struct{}),
			}
		},
		report:          newMockReport(replay.exceptionCh),
		PSCloseStrategy: cmd.PSCloseStrategyDirected,
	}
	require.NoError(t, replay.Start(cfg, nil, nil, &backend.BCConfig{}))

	command := newMockCommand(1)
	loader.writeCommand(command)
	require.Eventually(t, func() bool {
		replay.Lock()
		defer replay.Unlock()
		return connCount == 1
	}, 3*time.Second, 10*time.Millisecond)

	command = newMockCommand(2)
	loader.writeCommand(command)
	require.Eventually(t, func() bool {
		replay.Lock()
		defer replay.Unlock()
		return connCount == 2
	}, 3*time.Second, 10*time.Millisecond)

	replay.closeConnCh <- 1
	replay.closeConnCh <- 2
	loader.Close()
	require.Eventually(t, func() bool {
		replay.Lock()
		defer replay.Unlock()
		return replay.startTime.IsZero()
	}, 3*time.Second, 10*time.Millisecond)
}

func TestCloseConns(t *testing.T) {
	replay := NewReplay(zap.NewNop(), id.NewIDManager())
	defer replay.Close()

	i := 1
	loader := &customizedReader{
		getCmd: func() *cmd.Command {
			if i >= 2000 {
				return nil
			}
			command := newMockCommand(uint64(i))
			command.StartTs = time.Unix(0, 1)
			i++
			return command
		},
	}
	defer loader.Close()

	cfg := ReplayConfig{
		Input:     t.TempDir(),
		Username:  "u1",
		StartTime: time.Now(),
		readers:   []cmd.LineReader{loader},
		connCreator: func(connID uint64, _ uint64) conn.Conn {
			return &nopConn{
				connID:     connID,
				closeCh:    replay.closeConnCh,
				execInfoCh: replay.execInfoCh,
				stats:      &replay.replayStats,
			}
		},
		report:          newMockReport(replay.exceptionCh),
		PSCloseStrategy: cmd.PSCloseStrategyDirected,
	}
	require.NoError(t, replay.Start(cfg, nil, nil, &backend.BCConfig{}))
	replay.Wait()
}

func TestValidateCfg(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	cfgs := []ReplayConfig{
		{
			Username:  "u1",
			StartTime: now,
		},
		{
			Input:     dir,
			StartTime: now,
		},
		{
			Input:     dir,
			Username:  "u1",
			Speed:     0.01,
			StartTime: now,
		},
		{
			Input:     dir,
			Username:  "u1",
			Speed:     100,
			StartTime: now,
		},
		{
			Input:     dir,
			Username:  "u1",
			StartTime: now.Add(time.Hour),
		},
		{
			Input:     dir,
			Username:  "u1",
			StartTime: now.Add(-time.Hour),
		},
		{
			Input:          dir,
			CommandEndTime: time.Now(),
			Format:         cmd.FormatNative,
		},
	}

	for i, cfg := range cfgs {
		storage, err := cfg.Validate()
		require.Error(t, err, "case %d", i)
		if storage != nil && !reflect.ValueOf(storage).IsNil() {
			for _, s := range storage {
				s.Close()
			}
		}
	}
}

func TestValidateBufSize(t *testing.T) {
	dir := t.TempDir()
	base := func(bufSize int) ReplayConfig {
		return ReplayConfig{
			Input:           dir,
			Username:        "u1",
			StartTime:       time.Now().Add(time.Minute),
			PSCloseStrategy: cmd.PSCloseStrategyDirected,
			BufSize:         bufSize,
		}
	}
	for _, bufSize := range []int{0, 100000, maxBufSize} {
		cfg := base(bufSize)
		storages, err := cfg.Validate()
		require.NoError(t, err, "bufsize %d", bufSize)
		for _, storage := range storages {
			storage.Close()
		}
	}
	for _, bufSize := range []int{-1, maxBufSize + 1} {
		cfg := base(bufSize)
		storages, err := cfg.Validate()
		require.Error(t, err, "bufsize %d", bufSize)
		for _, storage := range storages {
			storage.Close()
		}
	}
}

func TestReplaySpeed(t *testing.T) {
	speeds := []float64{10, 1, 0.1}
	var lastTotalTime time.Duration
	replay := NewReplay(zap.NewNop(), id.NewIDManager())
	defer replay.Close()
	for _, speed := range speeds {
		cmdCh := make(chan *cmd.Command, 10)
		loader := newMockNormalLoader()
		cfg := ReplayConfig{
			Input:     t.TempDir(),
			Username:  "u1",
			Speed:     speed,
			StartTime: time.Now(),
			readers:   []cmd.LineReader{loader},
			report:    newMockReport(replay.exceptionCh),
			connCreator: func(connID uint64, _ uint64) conn.Conn {
				return &mockConn{
					connID:  connID,
					cmdCh:   cmdCh,
					closeCh: replay.closeConnCh,
					closed:  make(chan struct{}),
				}
			},
			PSCloseStrategy: cmd.PSCloseStrategyDirected,
		}

		now := time.Now()
		for i := range 10 {
			command := newMockCommand(1)
			command.StartTs = now.Add(time.Duration(i*10) * time.Millisecond)
			loader.writeCommand(command, cmd.FormatNative)
		}
		require.NoError(t, replay.Start(cfg, nil, nil, &backend.BCConfig{}))

		var firstTime, lastTime time.Time
		for i := range 10 {
			<-cmdCh
			if i == 0 {
				firstTime = time.Now()
				lastTime = firstTime
			} else {
				now = time.Now()
				interval := now.Sub(lastTime)
				lastTime = now
				t.Logf("speed: %f, i: %d, interval: %s", speed, i, interval)
				// CI is too unstable, comment this.
				// require.Greater(t, interval, time.Duration(float64(10*time.Millisecond)/speed)/2, "speed: %f, i: %d", speed, i)
			}
		}
		totalTime := lastTime.Sub(firstTime)
		require.Greater(t, totalTime, lastTotalTime, "speed: %f", speed)
		lastTotalTime = totalTime

		replay.Stop(nil, false)
		loader.Close()
	}
}

func TestProgress(t *testing.T) {
	dir := t.TempDir()
	meta := store.NewMeta(10*time.Second, 10, 0, "")
	storage, err := store.NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	require.NoError(t, meta.Write(storage, nil))
	loader := newMockNormalLoader()
	now := time.Now()
	defer loader.Close()

	// If the channel size is too small, there may be a deadlock.
	// ExecuteCmd waits for cmdCh <- data in a lock, while Progress() waits for the lock.
	cmdCh := make(chan *cmd.Command, 10)
	replay := NewReplay(zap.NewNop(), id.NewIDManager())
	defer replay.Close()
	cfg := ReplayConfig{
		Input:     dir,
		Username:  "u1",
		StartTime: time.Now(),
		readers:   []cmd.LineReader{loader},
		report:    newMockReport(replay.exceptionCh),
		connCreator: func(connID uint64, _ uint64) conn.Conn {
			return &mockConn{
				connID:  connID,
				cmdCh:   cmdCh,
				closeCh: replay.closeConnCh,
				closed:  make(chan struct{}),
			}
		},
		PSCloseStrategy: cmd.PSCloseStrategyDirected,
	}

	for i := range 2 {
		for range 10 {
			command := newMockCommand(1)
			command.StartTs = now.Add(time.Duration(i*10) * time.Millisecond)
			loader.writeCommand(command, cmd.FormatNative)
		}

		require.NoError(t, replay.Start(cfg, nil, nil, &backend.BCConfig{}))
		for range 10 {
			<-cmdCh
			progress, _, _, _, _, err := replay.Progress()
			require.NoError(t, err)
			require.GreaterOrEqual(t, progress, float64(i)/10)
			require.LessOrEqual(t, progress, 1.0)
			// Maybe unstable due to goroutine schedule.
			// require.LessOrEqual(t, progress, float64(i+2)/10)
		}
		replay.Wait()
	}
}

func TestPendingCmds(t *testing.T) {
	dir := t.TempDir()
	meta := store.NewMeta(10*time.Second, 20, 0, "")
	storage, err := store.NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	require.NoError(t, meta.Write(storage, nil))
	loader := newMockNormalLoader()
	defer loader.Close()

	lg, text := logger.CreateLoggerForTest(t)
	replay := NewReplay(lg, id.NewIDManager())
	defer replay.Close()
	cfg := ReplayConfig{
		Input:     dir,
		Username:  "u1",
		StartTime: time.Now(),
		readers:   []cmd.LineReader{loader},
		report:    newMockReport(replay.exceptionCh),
		connCreator: func(connID uint64, _ uint64) conn.Conn {
			return &mockPendingConn{
				connID:  connID,
				closeCh: replay.closeConnCh,
				closed:  make(chan struct{}),
				stats:   &replay.replayStats,
			}
		},
		abortThreshold:    15,
		slowDownThreshold: 10,
		slowDownFactor:    10 * time.Millisecond,
		PSCloseStrategy:   cmd.PSCloseStrategyDirected,
	}

	now := time.Now()
	for range 20 {
		command := newMockCommand(1)
		command.StartTs = now
		loader.writeCommand(command, cmd.FormatNative)
	}

	require.NoError(t, replay.Start(cfg, nil, nil, &backend.BCConfig{}))
	require.Eventually(t, func() bool {
		_, _, _, _, _, err := replay.Progress()
		return err != nil
	}, 5*time.Second, 10*time.Millisecond)
	progress, _, _, _, done, err := replay.Progress()
	require.NotEqualValues(t, 1, progress)
	require.True(t, done)
	require.Contains(t, err.Error(), "too many pending commands")
	logs := text.String()
	require.Contains(t, logs, `"extra_wait_time": "150ms"`)
	require.Contains(t, logs, "too many pending commands")
}

func TestLoadEncryptionKey(t *testing.T) {
	dir := t.TempDir()
	meta := store.NewMeta(10*time.Second, 20, 0, store.EncryptAes)
	storage, err := store.NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	keyFile := filepath.Join(dir, "encryption")
	key := make([]byte, 32)
	require.NoError(t, os.WriteFile(keyFile, key, 0600))
	require.NoError(t, meta.Sign(key))
	require.NoError(t, meta.Write(storage, nil))
	now := time.Now()

	tests := []struct {
		keyFile string
		err     string
	}{
		{
			err: "encryption",
		},
		{
			keyFile: "/nonexist",
			err:     "encryption",
		},
		{
			keyFile: keyFile,
		},
	}

	loader := newMockNormalLoader()
	defer loader.Close()
	cfg := ReplayConfig{
		Input:           dir,
		Username:        "u1",
		StartTime:       now,
		readers:         []cmd.LineReader{loader},
		PSCloseStrategy: cmd.PSCloseStrategyDirected,
	}
	for i, test := range tests {
		cfg.KeyFile = test.keyFile
		replay := NewReplay(zap.NewNop(), id.NewIDManager())
		cfg.report = newMockReport(replay.exceptionCh)
		err = replay.Start(cfg, nil, nil, &backend.BCConfig{})
		if len(test.err) > 0 {
			require.ErrorContains(t, err, test.err, "test %d", i)
		} else {
			require.NoError(t, err)
			replay.Lock()
			require.Equal(t, key, replay.cfg.encryptionKey)
			replay.Unlock()
			replay.Close()
		}
	}
}

func TestLoadPreviousEncryptionKey(t *testing.T) {
	dir := t.TempDir()
	storage, err := store.NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()

	oldKey := make([]byte, 32)
	for i := range oldKey {
		oldKey[i] = byte(i + 1)
	}
	newKey := make([]byte, 32)
	for i := range newKey {
		newKey[i] = byte(32 - i)
	}
	oldKeyFile := filepath.Join(dir, "old.key")
	newKeyFile := filepath.Join(dir, "new.key")
	require.NoError(t, os.WriteFile(oldKeyFile, oldKey, 0o600))
	require.NoError(t, os.WriteFile(newKeyFile, newKey, 0o600))

	meta := store.NewMeta(10*time.Second, 20, 0, store.EncryptAes)
	require.NoError(t, meta.Sign(oldKey))
	require.NoError(t, meta.Write(storage, nil))

	r := NewReplay(zap.NewNop(), id.NewIDManager())
	r.cfg = ReplayConfig{KeyFile: newKeyFile, PreviousKeyFiles: []string{oldKeyFile}}
	r.storages = []storeapi.Storage{storage}
	require.NoError(t, r.loadTrafficMeta())
	require.Equal(t, oldKey, r.cfg.encryptionKey)

	// A long-running watcher must stop accepting a retired key for new directories.
	cfg := config.NewConfig()
	cfg.Security.EncryptionKeyPath = newKeyFile
	r.cfg.DynamicInput = true
	r.cfg.ConfigGetter = &replayConfigGetter{cfg: cfg}
	_, _, err = r.readTrafficMeta(storage)
	require.ErrorContains(t, err, "authentication failed")
	cfg.Security.EncryptionPreviousKeyPaths = []string{oldKeyFile}
	_, reader, err := r.readTrafficMeta(storage)
	require.NoError(t, err)
	require.Equal(t, oldKey, reader.EncryptionKey)
}

func TestPlaintextMetaFileList(t *testing.T) {
	dir := t.TempDir()
	storage, err := store.NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	key := make([]byte, 32)
	keyFile := filepath.Join(t.TempDir(), "key")
	require.NoError(t, os.WriteFile(keyFile, key, 0600))
	meta := store.NewMeta(time.Second, 1, 0, "")
	require.NoError(t, meta.Sign(key))
	require.NoError(t, meta.Write(storage, nil))
	// The signed list is empty, so the extra file is skipped while reading.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "traffic-2026-12-16T12-00-00.log"), []byte("extra"), 0600))
	r := NewReplay(zap.NewNop(), id.NewIDManager())
	r.cfg = ReplayConfig{KeyFile: keyFile}
	r.storages = []storeapi.Storage{storage}
	require.NoError(t, r.loadTrafficMeta())
	require.NotNil(t, r.trafficFiles)
	require.Empty(t, r.trafficFiles)
	reader, err := store.NewReader(zap.NewNop(), storage, store.ReaderCfg{FileList: r.trafficFiles})
	require.NoError(t, err)
	buf := make([]byte, 8)
	_, _, err = reader.Read(buf)
	require.ErrorIs(t, err, io.EOF)
	reader.Close()
}

func TestRejectUnauthenticatedMeta(t *testing.T) {
	dir := t.TempDir()
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 1)
	}
	keyFile := filepath.Join(dir, "encryption")
	require.NoError(t, os.WriteFile(keyFile, key, 0600))
	storage, err := store.NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()

	unsigned := store.NewMeta(time.Second, 1, 0, "")
	require.NoError(t, unsigned.Write(storage, nil))
	cfg := ReplayConfig{
		Input:           dir,
		Username:        "u1",
		StartTime:       time.Now(),
		KeyFile:         keyFile,
		DryRun:          true,
		PSCloseStrategy: cmd.PSCloseStrategyDirected,
		readers:         []cmd.LineReader{newMockNormalLoader()},
	}
	replay := NewReplay(zap.NewNop(), id.NewIDManager())
	err = replay.Start(cfg, nil, nil, &backend.BCConfig{})
	require.ErrorContains(t, err, "no authentication tag")

	unsigned.EncryptMethod = "unknown"
	require.NoError(t, unsigned.Write(storage, nil))
	err = replay.Start(cfg, nil, nil, &backend.BCConfig{})
	require.ErrorContains(t, err, "unsupported encrypt method")

	signed := store.NewMeta(time.Second, 1, 0, store.EncryptAesGCM)
	require.NoError(t, signed.Sign(key))
	signed.EncryptMethod = ""
	require.NoError(t, signed.Write(storage, nil))
	err = replay.Start(cfg, nil, nil, &backend.BCConfig{})
	require.ErrorContains(t, err, "authentication failed")

	// A key is configured, so an unsigned meta is rejected. There is no plaintext override.
	plain := store.NewMeta(time.Second, 1, 0, "")
	require.NoError(t, plain.Write(storage, nil))
	err = replay.Start(cfg, nil, nil, &backend.BCConfig{})
	require.ErrorContains(t, err, "no authentication tag")

	encrypted := store.NewMeta(time.Second, 1, 0, store.EncryptAesGCM)
	require.NoError(t, encrypted.Sign(key))
	require.NoError(t, encrypted.Write(storage, nil))
	// Each replay owns its reader; a buffered decoder may still be exiting.
	cfg.readers = []cmd.LineReader{newMockNormalLoader()}
	replay = NewReplay(zap.NewNop(), id.NewIDManager())
	err = replay.Start(cfg, nil, nil, &backend.BCConfig{})
	require.NoError(t, err)
	replay.Lock()
	require.Equal(t, key, replay.cfg.encryptionKey)
	require.Equal(t, store.EncryptAesGCM, replay.meta.EncryptMethod)
	replay.Unlock()
	replay.Close()
}

func writeNativeCapture(t *testing.T, dir, method string, key []byte, queries ...string) *store.Meta {
	t.Helper()
	storage, err := store.NewStorage(dir)
	require.NoError(t, err)
	defer storage.Close()
	writer, err := store.NewWriter(zap.NewNop(), storage, store.WriterCfg{
		EncryptionMethod: method, EncryptionKey: key, FileSize: 1,
	})
	require.NoError(t, err)
	for i, query := range queries {
		var buf bytes.Buffer
		command := cmd.NewCommand(append([]byte{pnet.ComQuery.Byte()}, []byte(query)...), time.Now(), uint64(i+1))
		require.NoError(t, cmd.NewNativeEncoder().Encode(command, &buf))
		_, err = writer.Write(buf.Bytes())
		require.NoError(t, err)
	}
	require.NoError(t, writer.Close())
	meta := store.NewMeta(time.Second, uint64(len(queries)), 0, method)
	meta.Files = writer.(interface{ WrittenFiles() []store.FileInfo }).WrittenFiles()
	require.NoError(t, meta.Sign(key))
	require.NoError(t, meta.Write(storage, nil))
	return meta
}

func TestIgnoreErrorsRejectsBrokenCapture(t *testing.T) {
	for _, bufSize := range []int{0, 100} {
		for _, damage := range []string{"size", "missing", "authentication"} {
			t.Run(fmt.Sprintf("%s/buffer=%d", damage, bufSize), func(t *testing.T) {
				dir := t.TempDir()
				key := bytes.Repeat([]byte{1}, 32)
				keyFile := filepath.Join(t.TempDir(), "key")
				require.NoError(t, os.WriteFile(keyFile, key, 0600))
				meta := writeNativeCapture(t, dir, store.EncryptAesGCM, key, "select 1", "select 2")
				require.Len(t, meta.Files, 2)
				first := filepath.Join(dir, meta.Files[0].Name)
				switch damage {
				case "size":
					require.NoError(t, os.WriteFile(first, []byte("short"), 0600))
				case "missing":
					require.NoError(t, os.Remove(first))
				case "authentication":
					second := filepath.Join(dir, meta.Files[1].Name)
					raw, err := os.ReadFile(second)
					require.NoError(t, err)
					raw[len(raw)/2] ^= 1
					require.NoError(t, os.WriteFile(second, raw, 0600))
				}
				r := NewReplay(zap.NewNop(), id.NewIDManager())
				defer r.Close()
				require.NoError(t, r.Start(ReplayConfig{
					Input: dir, KeyFile: keyFile, StartTime: time.Now(), DryRun: true,
					Format: cmd.FormatNative, PSCloseStrategy: cmd.PSCloseStrategyDirected,
					IgnoreErrs: true, BufSize: bufSize,
				}, nil, nil, &backend.BCConfig{}))
				require.Eventually(t, func() bool {
					_, _, _, _, done, _ := r.Progress()
					return done
				}, 2*time.Second, time.Millisecond)
				r.Wait()
				require.ErrorIs(t, r.err, store.ErrReadTraffic)
				require.NotErrorIs(t, r.err, io.EOF)
			})
		}
	}
}

func TestDynamicInputAuthenticatesEachCapture(t *testing.T) {
	parent := t.TempDir()
	key := bytes.Repeat([]byte{2}, 32)
	keyFile := filepath.Join(t.TempDir(), "key")
	require.NoError(t, os.WriteFile(keyFile, key, 0600))
	encryptedDir := filepath.Join(parent, "capture-encrypted")
	writeNativeCapture(t, encryptedDir, store.EncryptAesGCM, key, "select 1")
	plainDir := filepath.Join(parent, "capture-plaintext")
	meta := writeNativeCapture(t, plainDir, "", key, "select 2")
	// Both readers must use their own method and signed list, ignoring extras.
	for _, dir := range []string{encryptedDir, plainDir} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "traffic-2099-01-01T00-00-00.log"), []byte("unlisted"), 0600))
	}
	for _, corruptMeta := range []bool{false, true} {
		t.Run(fmt.Sprintf("corrupt=%t", corruptMeta), func(t *testing.T) {
			if corruptMeta {
				storage, err := store.NewStorage(plainDir)
				require.NoError(t, err)
				meta.Cmds++
				require.NoError(t, meta.Write(storage, nil))
				storage.Close()
			}
			r := NewReplay(zap.NewNop(), id.NewIDManager())
			defer r.Close()
			require.NoError(t, r.Start(ReplayConfig{
				Input: filepath.Join(parent, "capture-"), KeyFile: keyFile,
				StartTime: time.Now(), DryRun: true, DynamicInput: true, ReplayerCount: 1,
				Format: cmd.FormatNative, PSCloseStrategy: cmd.PSCloseStrategyDirected,
			}, nil, nil, &backend.BCConfig{}))
			require.Eventually(t, func() bool {
				_, _, _, _, done, _ := r.Progress()
				return done
			}, 2*time.Second, time.Millisecond)
			r.Wait()
			if corruptMeta {
				require.ErrorIs(t, r.err, store.ErrReadTraffic)
				require.ErrorContains(t, r.err, "authentication failed")
			} else {
				require.NoError(t, r.err)
				require.Equal(t, uint64(2), r.replayStats.ReplayedCmds.Load())
			}
		})
	}
}

func TestDynamicInputWaitsForMeta(t *testing.T) {
	for _, completedSibling := range []bool{false, true} {
		t.Run(fmt.Sprintf("completed_sibling=%t", completedSibling), func(t *testing.T) {
			parent := t.TempDir()
			dir := filepath.Join(parent, "capture-pending")
			key := bytes.Repeat([]byte{3}, 32)
			keyFile := filepath.Join(t.TempDir(), "key")
			require.NoError(t, os.WriteFile(keyFile, key, 0600))
			var completed uint64
			if completedSibling {
				writeNativeCapture(t, filepath.Join(parent, "capture-completed"), store.EncryptAesGCM, key, "select 1")
				completed = 1
			}
			meta := writeNativeCapture(t, dir, store.EncryptAesGCM, key, "select 2")
			require.NoError(t, os.Remove(filepath.Join(dir, "meta")))
			r := NewReplay(zap.NewNop(), id.NewIDManager())
			defer r.Close()
			require.NoError(t, r.Start(ReplayConfig{
				Input: filepath.Join(parent, "capture-"), KeyFile: keyFile,
				StartTime: time.Now(), DryRun: true, DynamicInput: true, ReplayerCount: 1, BufSize: 100,
				Format: cmd.FormatNative, PSCloseStrategy: cmd.PSCloseStrategyDirected,
			}, nil, nil, &backend.BCConfig{}))
			require.Eventually(t, func() bool { return r.replayStats.ReplayedCmds.Load() == completed }, time.Second, time.Millisecond)
			require.Never(t, func() bool {
				_, _, _, _, done, _ := r.Progress()
				return done || r.replayStats.ReplayedCmds.Load() > completed
			}, 50*time.Millisecond, time.Millisecond)
			storage, err := store.NewStorage(dir)
			require.NoError(t, err)
			require.NoError(t, meta.Write(storage, nil))
			storage.Close()
			require.Eventually(t, func() bool {
				_, _, _, _, done, _ := r.Progress()
				return done
			}, 6*time.Second, time.Millisecond)
			r.Wait()
			require.NoError(t, r.err)
			require.Equal(t, completed+1, r.replayStats.ReplayedCmds.Load())
		})
	}
}

func TestDynamicInputWithoutAssignedDirectory(t *testing.T) {
	r := NewReplay(zap.NewNop(), id.NewIDManager())
	defer r.Close()
	require.NoError(t, r.Start(ReplayConfig{
		Input: filepath.Join(t.TempDir(), "capture-"), StartTime: time.Now(),
		DryRun: true, DynamicInput: true, ReplayerCount: 1,
		Format: cmd.FormatAuditLogPlugin, PSCloseStrategy: cmd.PSCloseStrategyDirected,
	}, nil, nil, &backend.BCConfig{}))
	require.Eventually(t, func() bool {
		_, _, _, _, done, _ := r.Progress()
		return done
	}, time.Second, time.Millisecond)
	r.Wait()
	require.NoError(t, r.err)
	require.Zero(t, r.replayStats.ReplayedCmds.Load())
}

func countFileScanners() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return bytes.Count(buf[:n], []byte("/store.(*rotateReader).openFileLoop("))
		}
		buf = make([]byte, len(buf)*2)
	}
}

func TestDynamicInputClosesReaders(t *testing.T) {
	for _, setupFailure := range []bool{true, false} {
		t.Run(fmt.Sprintf("setup_failure=%t", setupFailure), func(t *testing.T) {
			parent := t.TempDir()
			dir := filepath.Join(parent, "capture-a")
			key := bytes.Repeat([]byte{4}, 32)
			keyFile := filepath.Join(t.TempDir(), "key")
			require.NoError(t, os.WriteFile(keyFile, key, 0600))
			meta := writeNativeCapture(t, dir, "", key, "select 1")
			data, err := os.ReadFile(filepath.Join(dir, meta.Files[0].Name))
			require.NoError(t, err)
			for i := range 10 {
				name := fmt.Sprintf("traffic-2099-01-01T00-00-%02d.log", i)
				require.NoError(t, os.WriteFile(filepath.Join(dir, name), data, 0600))
				meta.Files = append(meta.Files, store.FileInfo{Name: name, Size: int64(len(data))})
			}
			require.NoError(t, meta.Sign(key))
			storage, err := store.NewStorage(dir)
			require.NoError(t, err)
			require.NoError(t, meta.Write(storage, nil))
			storage.Close()
			if setupFailure {
				dirB := filepath.Join(parent, "capture-b")
				writeNativeCapture(t, dirB, "", bytes.Repeat([]byte{5}, 32), "select 2")
			}
			scanners := countFileScanners()
			r := NewReplay(zap.NewNop(), id.NewIDManager())
			defer r.Close()
			require.NoError(t, r.Start(ReplayConfig{
				Input: filepath.Join(parent, "capture-"), KeyFile: keyFile,
				StartTime: time.Now(), DryRun: true, DynamicInput: true, ReplayerCount: 1,
				Format: cmd.FormatNative, PSCloseStrategy: cmd.PSCloseStrategyDirected, WaitOnEOF: true,
			}, nil, nil, &backend.BCConfig{}))
			if setupFailure {
				require.Eventually(t, func() bool {
					_, _, _, _, done, _ := r.Progress()
					return done
				}, time.Second, time.Millisecond)
				r.Wait()
				require.ErrorContains(t, r.err, "authentication failed")
			} else {
				require.Eventually(t, func() bool { return r.replayStats.ReplayedCmds.Load() > 0 }, time.Second, time.Millisecond)
				r.Stop(nil, false)
			}
			require.Eventually(t, func() bool { return countFileScanners() <= scanners }, time.Second, time.Millisecond,
				"dynamic readers retained file scanner goroutines")
		})
	}
}

func TestIgnoreErrors(t *testing.T) {
	replay := NewReplay(zap.NewNop(), id.NewIDManager())
	defer replay.Close()
	cmdCh := make(chan *cmd.Command, 10)
	loader := newMockNormalLoader()
	cfg := ReplayConfig{
		Input:      t.TempDir(),
		Username:   "u1",
		StartTime:  time.Now(),
		IgnoreErrs: true,
		readers:    []cmd.LineReader{loader},
		report:     newMockReport(replay.exceptionCh),
		connCreator: func(connID uint64, _ uint64) conn.Conn {
			return &mockConn{
				connID:  connID,
				cmdCh:   cmdCh,
				closeCh: replay.closeConnCh,
				closed:  make(chan struct{}),
			}
		},
		PSCloseStrategy: cmd.PSCloseStrategyDirected,
	}

	loader.write([]byte("invalid command\n"))
	now := time.Now()
	command := newMockCommand(1)
	command.StartTs = now
	loader.writeCommand(command, cmd.FormatAuditLogPlugin)
	require.NoError(t, replay.Start(cfg, nil, nil, &backend.BCConfig{}))

	<-cmdCh
	replay.Stop(nil, false)
	loader.Close()
}

func TestGracefulStop(t *testing.T) {
	replay := NewReplay(zap.NewNop(), id.NewIDManager())
	defer replay.Close()

	// Test 2 rounds to test that the graceful flag will be reset before each round.
	for n := 0; n < 2; n++ {
		i := 0
		loader := &customizedReader{
			getCmd: func() *cmd.Command {
				j := rand.Uint64N(100) + 1
				command := newMockCommand(j)
				i++
				command.StartTs = time.Unix(0, int64(i)*int64(time.Microsecond))
				return command
			},
		}

		cfg := ReplayConfig{
			Input:     t.TempDir(),
			Username:  "u1",
			StartTime: time.Now(),
			readers:   []cmd.LineReader{loader},
			connCreator: func(connID uint64, _ uint64) conn.Conn {
				return &mockDelayConn{
					stats:   &replay.replayStats,
					closeCh: replay.closeConnCh,
					connID:  connID,
				}
			},
			report:          newMockReport(replay.exceptionCh),
			PSCloseStrategy: cmd.PSCloseStrategyDirected,
		}
		require.NoError(t, replay.Start(cfg, nil, nil, &backend.BCConfig{}))

		time.Sleep(2 * time.Second)
		replay.Stop(errors.New("graceful stop"), true)
		// check that all the pending commands are replayed
		curCmdTs := replay.replayStats.CurCmdTs.Load()
		require.EqualValues(t, 0, replay.replayStats.PendingCmds.Load())
		require.EqualValues(t, curCmdTs, int64(replay.replayStats.ReplayedCmds.Load())*int64(time.Microsecond))
		_, _, lastTs, _, _, err := replay.Progress()
		require.ErrorContains(t, err, "graceful stop")
		require.Equal(t, curCmdTs, lastTs.UnixNano())
	}
}

func TestGracefulStopWaitOnEOF(t *testing.T) {
	replay := NewReplay(zap.NewNop(), id.NewIDManager())
	defer replay.Close()

	cfg := ReplayConfig{
		Input:           t.TempDir(),
		Format:          cmd.FormatAuditLogPlugin,
		StartTime:       time.Now().Add(-time.Second),
		DryRun:          true,
		WaitOnEOF:       true,
		PSCloseStrategy: cmd.PSCloseStrategyDirected,
	}
	require.NoError(t, replay.Start(cfg, nil, nil, &backend.BCConfig{}))

	time.Sleep(50 * time.Millisecond)
	done := make(chan struct{})
	go func() {
		replay.Stop(errors.New("graceful stop"), true)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for graceful stop to cancel wait-on-eof reader")
	}
}

func BenchmarkMultiBufferedDecoder(b *testing.B) {
	bufferSizes := []int{-1, 0, 1, 2, 4, 8, 16, 32, 64, 128, 256}
	readerCounts := []int{1, 2, 4, 8, 16, 32}

	for _, bufSize := range bufferSizes {
		for _, readerCount := range readerCounts {
			b.Run(fmt.Sprintf("BufSize%d/ReaderCount%d", bufSize, readerCount), func(b *testing.B) {
				ctx := context.Background()
				readers := make([]cmd.LineReader, readerCount)
				for i := range readers {
					readers[i] = &endlessReader{
						line: `[2025/09/14 16:16:31.720 +08:00] [INFO] [logger.go:77] [ID=17571494330] [TIMESTAMP=2025/09/14 16:16:53.720 +08:10] [EVENT_CLASS=GENERAL] [EVENT_SUBCLASS=] [STATUS_CODE=0] [COST_TIME=1336.083] [HOST=127.0.0.1] [CLIENT_IP=127.0.0.1] [USER=root] [DATABASES="[]"] [TABLES="[]"] [SQL_TEXT="select \"[=]\""] [ROWS=0] [CONNECTION_ID=3695181836] [CLIENT_PORT=63912] [PID=61215] [COMMAND=Query] [SQL_STATEMENTS=Select] [EXECUTE_PARAMS="[]"] [CURRENT_DB=b] [EVENT=COMPLETED]`,
					}
				}
				r := &replay{
					cfg: ReplayConfig{
						Format: cmd.FormatAuditLogPlugin,
					},
				}
				decoder, err := r.constructMergeDecoders(ctx, readers)
				require.NoError(b, err)

				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					_, err := decoder.Decode()
					require.NoError(b, err)
				}
			})
		}
	}
}

func TestDryRun(t *testing.T) {
	replay := NewReplay(zap.NewNop(), id.NewIDManager())
	defer replay.Close()
	loader := newMockNormalLoader()
	cfg := ReplayConfig{
		DryRun:          true,
		Input:           t.TempDir(),
		StartTime:       time.Now(),
		readers:         []cmd.LineReader{loader},
		PSCloseStrategy: cmd.PSCloseStrategyDirected,
	}

	loader.write([]byte("invalid command\n"))
	now := time.Now()
	command := newMockCommand(1)
	command.StartTs = now
	loader.writeCommand(command, cmd.FormatAuditLogPlugin)
	require.NoError(t, replay.Start(cfg, nil, nil, &backend.BCConfig{}))
	loader.Close()
}

func TestLoadFromCheckpoint(t *testing.T) {
	tests := []struct {
		checkpointData string
		setupFile      bool
		fileNotExists  bool
		expectedError  bool
		cmdTs          int64
		cmdEndTs       int64
	}{
		{
			checkpointData: "",
			setupFile:      false,
			expectedError:  false,
		},
		{
			checkpointData: "",
			setupFile:      false,
			expectedError:  false,
			fileNotExists:  true,
		},
		{
			checkpointData: `{"cur_cmd_ts":1640995200000000000,"cur_cmd_end_ts":1640995300000000000}`,
			setupFile:      true,
			expectedError:  false,
			cmdTs:          1640995200000000000,
			cmdEndTs:       1640995300000000000,
		},
		{
			checkpointData: `{"cur_cmd_ts":1640995200000000000,"cur_cmd_end_ts":0}`,
			setupFile:      true,
			expectedError:  false,
			cmdTs:          1640995200000000000,
		},
		{
			checkpointData: `{"cur_cmd_ts":0,"cur_cmd_end_ts":1640995300000000000}`,
			setupFile:      true,
			expectedError:  false,
			cmdEndTs:       1640995300000000000,
		},
		{
			checkpointData: `{invalid json}`,
			setupFile:      true,
			expectedError:  true,
		},
		{
			checkpointData: "",
			setupFile:      true,
			expectedError:  false,
		},
	}

	for i, tt := range tests {
		t.Run(fmt.Sprintf("case %d", i), func(t *testing.T) {
			cfg := &ReplayConfig{Format: cmd.FormatAuditLogPlugin}

			if tt.fileNotExists {
				cfg.CheckPointFilePath = filepath.Join(t.TempDir(), "nonexistent.json")
			} else if tt.setupFile {
				tmpDir := t.TempDir()
				checkpointFile := filepath.Join(tmpDir, "checkpoint.json")
				err := os.WriteFile(checkpointFile, []byte(tt.checkpointData), 0644)
				require.NoError(t, err)
				cfg.CheckPointFilePath = checkpointFile
			}

			err := cfg.LoadFromCheckpoint()

			if tt.expectedError {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)

			if tt.cmdTs > 0 {
				expectedStartTime := time.Unix(0, tt.cmdTs)
				require.Equal(t, expectedStartTime, cfg.CommandStartTime)
			} else {
				require.True(t, cfg.CommandStartTime.IsZero())
			}

			if tt.cmdEndTs > 0 {
				expectedEndTime := time.Unix(0, tt.cmdEndTs)
				require.Equal(t, expectedEndTime, cfg.CommandEndTime)
			} else {
				require.True(t, cfg.CommandEndTime.IsZero())
			}
		})
	}

	allowed := t.TempDir()
	outside := t.TempDir()
	outsideFile := filepath.Join(outside, "checkpoint.json")
	require.NoError(t, os.WriteFile(outsideFile, []byte(`{"cur_cmd_ts":1640995200000000000}`), 0644))
	link := filepath.Join(allowed, "checkpoint.json")
	require.NoError(t, os.Symlink(outsideFile, link))
	cfg := &ReplayConfig{Format: cmd.FormatAuditLogPlugin, CheckPointFilePath: link, AllowedDirs: []string{allowed}}
	require.Error(t, cfg.LoadFromCheckpoint())
	require.True(t, cfg.CommandStartTime.IsZero())
}

func TestSaveCurrentStateLoop(t *testing.T) {
	t.Run("stops when context is cancelled", func(t *testing.T) {
		tmpDir := t.TempDir()
		checkpointFile := filepath.Join(tmpDir, "checkpoint.json")

		replay := &replay{
			lg: zap.NewNop(),
			cfg: ReplayConfig{
				CheckPointFilePath: checkpointFile,
			},
		}

		ctx, cancel := context.WithCancel(context.Background())

		wg := &sync.WaitGroup{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			replay.saveCheckpointLoop(ctx)
		}()

		replay.replayStats.CurCmdTs.Store(1234567890)
		replay.replayStats.CurCmdEndTs.Store(9876543210)

		require.Eventually(t, func() bool {
			cfg := &ReplayConfig{CheckPointFilePath: checkpointFile, Format: cmd.FormatAuditLogPlugin}
			_ = cfg.LoadFromCheckpoint()

			return cfg.CommandStartTime.UnixNano() == 1234567890 &&
				cfg.CommandEndTime.UnixNano() == 9876543210
		}, 1*time.Second, 10*time.Millisecond, "checkpoint file should be updated with current state")

		cancel()
		wg.Wait()
	})

	t.Run("file truncation on overwrite", func(t *testing.T) {
		tmpDir := t.TempDir()
		checkpointFile := filepath.Join(tmpDir, "checkpoint.json")

		largeData := `{"cur_cmd_ts":1640995200000000000,"cur_cmd_end_ts":1640995300000000000,"large_field":"` + strings.Repeat("x", 1000) + `"}`
		err := os.WriteFile(checkpointFile, []byte(largeData), 0644)
		require.NoError(t, err)

		replay := &replay{
			lg: zap.NewNop(),
			cfg: ReplayConfig{
				CheckPointFilePath: checkpointFile,
			},
		}

		testCmdTs := time.Now().UnixNano()
		testCmdEndTs := time.Now().Add(time.Second).UnixNano()
		replay.replayStats.CurCmdTs.Store(testCmdTs)
		replay.replayStats.CurCmdEndTs.Store(testCmdEndTs)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		wg := &sync.WaitGroup{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			replay.saveCheckpointLoop(ctx)
		}()

		require.Eventually(t, func() bool {
			data, err := os.ReadFile(checkpointFile)
			if err != nil {
				return false
			}
			return len(data) < len(largeData) && len(data) > 0
		}, 1*time.Second, 10*time.Millisecond, "checkpoint file should be overwritten with smaller data")

		data, err := os.ReadFile(checkpointFile)
		require.NoError(t, err)

		var state replayCheckpoint
		err = json.Unmarshal(data, &state)
		require.NoError(t, err)
		require.Equal(t, testCmdTs, state.CurCmdTs)
		require.Equal(t, testCmdEndTs, state.CurCmdEndTs)

		cancel()
		wg.Wait()
	})
}

func TestDynamicInput(t *testing.T) {
	// To run this test on S3, please set the S3_URL_FOR_TEST environment variable.
	// Example: s3://test-bucket/tidb-?force-path-style=true&endpoint=http://127.0.0.1:9000&access-key=minioadmin&secret-access-key=minioadmin&provider=minio
	// Or any valid S3 URL.

	tempDir := t.TempDir()
	url := tempDir + "/tidb-"

	if s3Addr, ok := os.LookupEnv("S3_URL_FOR_TEST"); ok {
		url = s3Addr
	}

	replay := NewReplay(zap.NewNop(), id.NewIDManager())
	defer replay.Close()

	replay.cfg = ReplayConfig{
		Input:           url + "," + url,
		Username:        "u1",
		StartTime:       time.Now(),
		PSCloseStrategy: cmd.PSCloseStrategyDirected,
		DynamicInput:    true,
		ReplayerCount:   3,
		ReplayerIndex:   1,
		Format:          cmd.FormatAuditLogPlugin,
	}
	// Validate should fail because we have multiple inputs
	_, err := replay.cfg.Validate()
	require.Error(t, err)

	replay.cfg.Input = url
	storages, err := replay.cfg.Validate()
	require.NoError(t, err)
	replay.storages = storages
	defer func() {
		for _, s := range storages {
			s.Close()
		}
	}()

	dirWatcherInterval := 100 * time.Millisecond
	store.SetDirWatcherPollIntervalForTest(dirWatcherInterval)

	auditLog := `[2025/09/08 21:16:29.585 +08:00] [INFO] [logger.go:77] [ID=17573373891] [TIMESTAMP=2025/09/06 16:16:29.585 +08:10] [EVENT_CLASS=GENERAL] [EVENT_SUBCLASS=] [STATUS_CODE=0] [COST_TIME=1057.834] [HOST=127.0.0.1] [CLIENT_IP=127.0.0.1] [USER=root] [DATABASES="[]"] [TABLES="[]"] [SQL_TEXT="select 1"] [ROWS=0] [CONNECTION_ID=3695181836] [CLIENT_PORT=52611] [PID=89967] [COMMAND=Query] [SQL_STATEMENTS=Set] [EXECUTE_PARAMS="[]"] [CURRENT_DB=] [EVENT=COMPLETED]
		[2025/09/09 21:16:29.585 +08:00] [INFO] [logger.go:77] [ID=17573373891] [TIMESTAMP=2025/09/07 16:16:29.585 +08:10] [EVENT_CLASS=GENERAL] [EVENT_SUBCLASS=] [STATUS_CODE=0] [COST_TIME=1057.834] [HOST=127.0.0.1] [CLIENT_IP=127.0.0.1] [USER=root] [DATABASES="[]"] [TABLES="[]"] [SQL_TEXT="select 2"] [ROWS=0] [CONNECTION_ID=3695181836] [CLIENT_PORT=52611] [PID=89967] [COMMAND=Query] [SQL_STATEMENTS=Set] [EXECUTE_PARAMS="[]"] [CURRENT_DB=] [EVENT=COMPLETED]
		[2025/09/10 21:16:29.585 +08:00] [INFO] [logger.go:77] [ID=17573373891] [TIMESTAMP=2025/09/08 16:16:29.585 +08:10] [EVENT_CLASS=GENERAL] [EVENT_SUBCLASS=] [STATUS_CODE=0] [COST_TIME=1057.834] [HOST=127.0.0.1] [CLIENT_IP=127.0.0.1] [USER=root] [DATABASES="[]"] [TABLES="[]"] [SQL_TEXT="select 3"] [ROWS=0] [CONNECTION_ID=3695181836] [CLIENT_PORT=52611] [PID=89967] [COMMAND=Query] [SQL_STATEMENTS=Set] [EXECUTE_PARAMS="[]"] [CURRENT_DB=] [EVENT=COMPLETED]`

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Get a list of files whose hash locates in 0
	locateZeroDirs := []string{}
	otherDirs := []string{}
	for i := 0; len(locateZeroDirs) < 2 || len(otherDirs) < 1; i++ {
		filename := fmt.Sprintf("tidb-%d/", i)
		if _, ok := storages[0].(*objstore.LocalStorage); ok {
			filename = tempDir + "/" + filename
		}

		h := fnv.New64a()
		// error is never returned for Hash
		_, _ = h.Write([]byte(filename))
		sum := h.Sum64()

		if sum%replay.cfg.ReplayerCount == replay.cfg.ReplayerIndex {
			if len(locateZeroDirs) < 2 {
				locateZeroDirs = append(locateZeroDirs, fmt.Sprintf("tidb-%d", i))
			}
		} else {
			if len(otherDirs) < 1 {
				otherDirs = append(otherDirs, fmt.Sprintf("tidb-%d", i))
			}
		}
	}

	// This decoder should be able to read the files in locateZeroDirs[0], locateZeroDirs[1], ...
	err = storages[0].WriteFile(ctx, fmt.Sprintf("%s/tidb-audit-2006-01-02T15-04-05.log", locateZeroDirs[0]), []byte(auditLog))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, storages[0].DeleteFile(ctx, fmt.Sprintf("%s/tidb-audit-2006-01-02T15-04-05.log", locateZeroDirs[0])))
	}()

	// don't use buffer to avoid exhausting S3 file too fast
	chanBufForEachDecoder = 0
	decoder, err := replay.constructDynamicDecoder(ctx)
	require.NoError(t, err)

	// Decode the first command `SELECT 1` from tidb-0
	command, err := decoder.Decode()
	require.NoError(t, err)
	require.Equal(t, append([]byte{pnet.ComQuery.Byte()}, []byte("select 1")...), command.Payload)
	require.NoError(t, err)

	// Add a new log to otherDirs[0], which should not be read by this replayer
	err = storages[0].WriteFile(ctx, fmt.Sprintf("%s/tidb-audit-2006-01-02T15-04-05.log", otherDirs[0]), []byte(auditLog))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, storages[0].DeleteFile(ctx, fmt.Sprintf("%s/tidb-audit-2006-01-02T15-04-05.log", otherDirs[0])))
	}()
	time.Sleep(3 * dirWatcherInterval)

	// Still decode the second command `SELECT 2` from tidb-0
	command, err = decoder.Decode()
	require.NoError(t, err)
	require.Equal(t, append([]byte{pnet.ComQuery.Byte()}, []byte("select 2")...), command.Payload)

	// Add a new log to locateZeroDirs[1], which should be read by this replayer
	err = storages[0].WriteFile(ctx, fmt.Sprintf("%s/tidb-audit-2006-01-02T15-04-05.log", locateZeroDirs[1]), []byte(auditLog))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, storages[0].DeleteFile(ctx, fmt.Sprintf("%s/tidb-audit-2006-01-02T15-04-05.log", locateZeroDirs[1])))
	}()
	time.Sleep(3 * dirWatcherInterval)

	// Decode the command `SELECT 1` from locateZeroDirs[1]
	command, err = decoder.Decode()
	require.NoError(t, err)
	require.Equal(t, append([]byte{pnet.ComQuery.Byte()}, []byte("select 1")...), command.Payload)

	// Then, the following commands should be `SELECT 2`, `SELECT 3`, `SELECT 3`, EOF
	for _, expectedSQL := range []string{"select 2", "select 3", "select 3"} {
		command, err = decoder.Decode()
		require.NoError(t, err)
		require.Equal(t, append([]byte{pnet.ComQuery.Byte()}, []byte(expectedSQL)...), command.Payload)
	}

	_, err = decoder.Decode()
	require.ErrorIs(t, err, io.EOF)
}

func TestGetDirForInput(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{
			input:    "/path/to/dir",
			expected: "/path/to",
		},
		{
			input:    "/path/to/dir/",
			expected: "/path/to/dir",
		},
		{
			input:    "s3://bucket/prefix-xyz?param=1",
			expected: "s3://bucket/?param=1",
		},
		{
			input:    "s3://bucket/prefix-xyz/",
			expected: "s3://bucket/prefix-xyz",
		},
		{
			input:    "s3://bucket/prefix-xyz/subdir",
			expected: "s3://bucket/prefix-xyz",
		},
		{
			input:    "/data/replay/%2e%2e/%2e%2e/etc",
			expected: "/data/replay/%2e%2e/%2e%2e",
		},
		{
			input:    "/data/replay/%2e%2e%2f%2e%2e%2fetc",
			expected: "/data/replay",
		},
		{
			input:    "/data/replay/job?extra",
			expected: "/data/replay",
		},
		{
			input:    "/data/replay/job#frag",
			expected: "/data/replay",
		},
		{
			input:    "/data/replay/my dir/job",
			expected: "/data/replay/my dir",
		},
		{
			input:    "/data/replay/10.0.0.1:4000/job",
			expected: "/data/replay/10.0.0.1:4000",
		},
		{
			input:    "file:/tmp/traffic/job",
			expected: "file:/tmp/traffic",
		},
		{
			input:    "file:///tmp/traffic/job",
			expected: "file:///tmp/traffic",
		},
	}

	for i, tt := range tests {
		t.Run(fmt.Sprintf("case %d", i), func(t *testing.T) {
			result, err := DirForInput(tt.input)
			require.NoError(t, err)
			require.Equal(t, tt.expected, result)
		})
	}
}

func TestRecordExecInfoLoop(t *testing.T) {
	redactOff := config.RedactInfoLogOff
	redactMarker := config.RedactInfoLogMarker
	tests := []struct {
		execInfo conn.ExecInfo
		redact   *config.RedactInfoLogType
		log      string
	}{
		{
			execInfo: conn.ExecInfo{
				Command: &cmd.Command{
					CurDB:   "db1",
					Type:    pnet.ComQuery,
					Payload: append([]byte{pnet.ComQuery.Byte()}, []byte("select 1")...),
				},
				CostTime: time.Second,
			},
			log: "{\"sql\":\"select ?\",\"db\":\"db1\",\"cost\":\"1000.000\",\"ex_time\":\"20250906 17:03:50.222\"}\n",
		},
		{
			execInfo: conn.ExecInfo{
				Command: &cmd.Command{
					CurDB:   "db1",
					Type:    pnet.ComQuery,
					Payload: append([]byte{pnet.ComQuery.Byte()}, []byte("insert into t values(1)")...),
				},
				CostTime: time.Millisecond,
			},
			log: "{\"sql\":\"insert into `t` values ( ? )\",\"db\":\"db1\",\"cost\":\"1.000\",\"ex_time\":\"20250906 17:03:50.222\"}\n",
		},
		{
			execInfo: conn.ExecInfo{
				Command: &cmd.Command{
					CurDB:   "db1",
					Type:    pnet.ComQuery,
					Payload: append([]byte{pnet.ComQuery.Byte()}, []byte("insert into t values(1, 2),(3,4)")...),
				},
				CostTime: 1234567,
			},
			log: "{\"sql\":\"insert into `t` values ( ... )\",\"db\":\"db1\",\"cost\":\"1.235\",\"ex_time\":\"20250906 17:03:50.222\"}\n",
		},
		{
			execInfo: conn.ExecInfo{
				Command: &cmd.Command{
					CurDB:   "db1",
					Type:    pnet.ComQuery,
					Payload: append([]byte{pnet.ComQuery.Byte()}, []byte("select * from where id in (1, 2)")...),
				},
				CostTime: 1234567,
			},
			log: "{\"sql\":\"select * from where `id` in ( ... )\",\"db\":\"db1\",\"cost\":\"1.235\",\"ex_time\":\"20250906 17:03:50.222\"}\n",
		},
		{
			execInfo: conn.ExecInfo{
				Command: &cmd.Command{
					Type:         pnet.ComStmtExecute,
					PreparedStmt: "select ?",
				},
				CostTime: 9999 * time.Microsecond,
			},
			log: "{\"sql\":\"select ?\",\"db\":\"\",\"cost\":\"9.999\",\"ex_time\":\"20250906 17:03:50.222\"}\n",
		},
		{
			execInfo: conn.ExecInfo{
				Command: &cmd.Command{
					Type:         pnet.ComStmtExecute,
					PreparedStmt: "select \n\"\"",
				},
				CostTime: 9999 * time.Microsecond,
			},
			log: "{\"sql\":\"select ?\",\"db\":\"\",\"cost\":\"9.999\",\"ex_time\":\"20250906 17:03:50.222\"}\n",
		},
		{
			execInfo: conn.ExecInfo{
				Command: &cmd.Command{
					Type:    pnet.ComQuery,
					Payload: append([]byte{pnet.ComQuery.Byte()}, []byte("select 'query-secret'")...),
				},
				CostTime: time.Millisecond,
			},
			redact: &redactOff,
			log:    "{\"sql\":\"select 'query-secret'\",\"db\":\"\",\"cost\":\"1.000\",\"ex_time\":\"20250906 17:03:50.222\"}\n",
		},
		{
			execInfo: conn.ExecInfo{
				Command: &cmd.Command{
					Type:         pnet.ComStmtExecute,
					PreparedStmt: "select 'prepared-secret'",
				},
				CostTime: time.Millisecond,
			},
			redact: &redactMarker,
			log:    "{\"sql\":\"select ‹prepared-secret›\",\"db\":\"\",\"cost\":\"1.000\",\"ex_time\":\"20250906 17:03:50.222\"}\n",
		},
		{
			execInfo: conn.ExecInfo{
				Command: &cmd.Command{
					Type:    pnet.ComInitDB,
					Payload: []byte{pnet.ComInitDB.Byte()},
				},
				CostTime: time.Millisecond,
			},
		},
		{
			execInfo: conn.ExecInfo{
				Command: &cmd.Command{
					Type:         pnet.ComStmtPrepare,
					PreparedStmt: "select ?",
					Payload:      pnet.MakePrepareStmtRequest("select ?"),
				},
				CostTime: time.Millisecond,
			},
		},
	}

	startTime := time.Date(2025, 9, 6, 17, 3, 50, 222000000, time.UTC)
	for i, test := range tests {
		replay := NewReplay(zap.NewNop(), id.NewIDManager())
		dir := t.TempDir()
		replay.cfg = ReplayConfig{
			OutputPath: filepath.Join(dir, "replay.log"),
		}
		if test.redact != nil {
			cfg := config.NewConfig()
			cfg.Security.RedactInfoLog = *test.redact
			replay.cfg.ConfigGetter = &replayConfigGetter{cfg: cfg}
		}
		replay.execInfoCh = make(chan conn.ExecInfo, 1)
		replay.wg.Run(replay.recordExecInfoLoop, zap.NewNop())
		test.execInfo.StartTime = startTime
		replay.execInfoCh <- test.execInfo
		close(replay.execInfoCh)
		replay.Close()

		if len(test.log) > 0 {
			var log string
			require.Eventually(t, func() bool {
				data, _ := os.ReadFile(replay.cfg.OutputPath)
				if len(data) == 0 {
					return false
				}
				log = hack.String(data)
				return true
			}, 3*time.Second, 10*time.Millisecond)
			require.Equal(t, test.log, log, "case %d", i)
		} else {
			time.Sleep(100 * time.Millisecond)
			data, _ := os.ReadFile(replay.cfg.OutputPath)
			require.Empty(t, data)
		}
	}
}

func TestDynamicInputCoverAllDirectories(t *testing.T) {
	const maxDirectoriesCount = 50
	const maxCommandsPerFile = 20
	const auditlogFileName = "tidb-audit-2025-12-16T13-42-55.511.log"

	tempDir := t.TempDir()
	url := tempDir + "/tidb-"

	directoriesCount := rand.Uint64N(maxDirectoriesCount) + 1
	for i := range directoriesCount {
		dir := fmt.Sprintf("%s%d", url, i)
		require.NoError(t, os.MkdirAll(dir, 0755))
	}

	expectCommandCount := 0
	for i := range directoriesCount {
		dir := fmt.Sprintf("%s%d", url, i)
		logFile, err := os.OpenFile(filepath.Join(dir, auditlogFileName), os.O_CREATE|os.O_WRONLY, 0644)
		require.NoError(t, err)

		commandCount := rand.Uint64N(maxCommandsPerFile) + 1
		for range commandCount {
			expectCommandCount += 1
			_, err := logFile.WriteString(`[2025/09/08 21:16:29.585 +08:00] [INFO] [logger.go:77] [ID=17573373891] [TIMESTAMP=2025/09/06 16:16:29.585 +08:10] [EVENT_CLASS=GENERAL] [EVENT_SUBCLASS=] [STATUS_CODE=0] [COST_TIME=1057.834] [HOST=127.0.0.1] [CLIENT_IP=127.0.0.1] [USER=root] [DATABASES="[]"] [TABLES="[]"] [SQL_TEXT="select 1"] [ROWS=0] [CONNECTION_ID=3695181836] [CLIENT_PORT=52611] [PID=89967] [COMMAND=Query] [SQL_STATEMENTS=Set] [EXECUTE_PARAMS="[]"] [CURRENT_DB=] [EVENT=COMPLETED]`)
			require.NoError(t, err)
			_, err = logFile.WriteString("\n")
			require.NoError(t, err)
		}
	}

	// For static replayer
	staticReplayer := NewReplay(zap.NewNop(), id.NewIDManager())
	defer staticReplayer.Close()

	staticUrl := ""
	for i := range directoriesCount {
		if i > 0 {
			staticUrl += ","
		}
		staticUrl += fmt.Sprintf("%s%d", url, i)
	}

	staticReplayer.cfg = ReplayConfig{
		Input:           staticUrl,
		Username:        "u1",
		StartTime:       time.Now(),
		PSCloseStrategy: cmd.PSCloseStrategyDirected,
		Format:          cmd.FormatAuditLogPlugin,
	}
	storages, err := staticReplayer.cfg.Validate()
	require.NoError(t, err)
	staticReplayer.storages = storages

	readers, err := staticReplayer.constructReaders()
	require.NoError(t, err)
	staticDecoder, err := staticReplayer.constructStaticDecoder(context.Background(), readers)
	require.NoError(t, err)

	actualCommandCount := 0
	for {
		cmd, err := staticDecoder.Decode()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		require.Equal(t, append([]byte{pnet.ComQuery.Byte()}, []byte("select 1")...), cmd.Payload)

		actualCommandCount++
	}
	require.Equal(t, expectCommandCount, actualCommandCount)

	// For dynamic input
	replayerCount := rand.Uint64N(maxDirectoriesCount) + 1
	actualCommandCount = 0
	for replayerIndex := range replayerCount {
		dynamicReplayer := NewReplay(zap.NewNop(), id.NewIDManager())

		dynamicReplayer.cfg = ReplayConfig{
			Input:           url,
			Username:        "u1",
			StartTime:       time.Now(),
			PSCloseStrategy: cmd.PSCloseStrategyDirected,
			DynamicInput:    true,
			ReplayerCount:   replayerCount,
			ReplayerIndex:   replayerIndex,
			Format:          cmd.FormatAuditLogPlugin,
		}
		storages, err := dynamicReplayer.cfg.Validate()
		require.NoError(t, err)
		dynamicReplayer.storages = storages

		decoder, err := dynamicReplayer.constructDynamicDecoder(context.Background())
		require.NoError(t, err)

		for {
			cmd, err := decoder.Decode()
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			require.Equal(t, append([]byte{pnet.ComQuery.Byte()}, []byte("select 1")...), cmd.Payload)

			actualCommandCount++
		}

		dynamicReplayer.Close()
	}
	require.Equal(t, expectCommandCount, actualCommandCount)
}

func TestWaitUntil(t *testing.T) {
	replay := NewReplay(zap.NewNop(), id.NewIDManager())
	defer replay.Close()
	loader := newMockNormalLoader()
	startReplayTime := time.Now()
	waitUntil := startReplayTime.Add(500 * time.Millisecond)
	cfg := ReplayConfig{
		DryRun:          true,
		Input:           t.TempDir(),
		StartTime:       waitUntil,
		readers:         []cmd.LineReader{loader},
		PSCloseStrategy: cmd.PSCloseStrategyDirected,
	}

	now := time.Now()
	command := newMockCommand(1)
	command.StartTs = now
	loader.writeCommand(command, cmd.FormatAuditLogPlugin)
	require.NoError(t, replay.Start(cfg, nil, nil, &backend.BCConfig{}))
	loader.Close()

	require.Eventually(t, func() bool {
		return replay.replayStats.CurCmdTs.Load() != 0
	}, time.Second*5, time.Millisecond)
	actualStartTime := time.Now()
	require.GreaterOrEqual(t, actualStartTime.Sub(startReplayTime), 500*time.Millisecond)
}

func TestResetStatsForEachReplay(t *testing.T) {
	replay := NewReplay(zap.NewNop(), id.NewIDManager())
	defer replay.Close()

	const auditlogFileName = "tidb-audit-2025-09-04T13-42-55.511.log"
	tempDir := t.TempDir()
	dir := tempDir + "/tidb-0"
	require.NoError(t, os.MkdirAll(dir, 0755))
	logFilePath := filepath.Join(dir, auditlogFileName)
	logFile, err := os.OpenFile(logFilePath, os.O_CREATE|os.O_WRONLY, 0644)
	require.NoError(t, err)

	// Write 2 commands to the log file
	for range 2 {
		_, err := logFile.WriteString(`[2025/09/08 21:16:29.585 +08:00] [INFO] [logger.go:77] [ID=17573373891] [TIMESTAMP=2025/09/06 16:16:29.585 +08:10] [EVENT_CLASS=GENERAL] [EVENT_SUBCLASS=] [STATUS_CODE=0] [COST_TIME=1057.834] [HOST=127.0.0.1] [CLIENT_IP=127.0.0.1] [USER=root] [DATABASES="[]"] [TABLES="[]"] [SQL_TEXT="select 1"] [ROWS=0] [CONNECTION_ID=3695181836] [CLIENT_PORT=52611] [PID=89967] [COMMAND=Query] [SQL_STATEMENTS=Set] [EXECUTE_PARAMS="[]"] [CURRENT_DB=] [EVENT=COMPLETED]`)
		require.NoError(t, err)
		_, err = logFile.WriteString("\n")
		require.NoError(t, err)
	}

	cfg := ReplayConfig{
		Input:           tempDir + "/tidb-",
		Username:        "u1",
		StartTime:       time.Now(),
		DryRun:          true,
		report:          newMockReport(replay.exceptionCh),
		PSCloseStrategy: cmd.PSCloseStrategyDirected,
		DynamicInput:    true,
		ReplayerCount:   1,
		ReplayerIndex:   0,
		Format:          cmd.FormatAuditLogPlugin,
	}
	require.NoError(t, replay.Start(cfg, nil, nil, &backend.BCConfig{}))
	replay.Wait()

	// After the first execute, the stats should be updated
	require.EqualValues(t, 2, replay.replayStats.ReplayedCmds.Load())
	require.EqualValues(t, 0, replay.replayStats.PendingCmds.Load())

	// For the next replay, write a new command to the log file
	_, err = logFile.WriteString(`[2025/09/08 21:16:29.585 +08:00] [INFO] [logger.go:77] [ID=17573373891] [TIMESTAMP=2025/09/06 10:16:29.585 +08:10] [EVENT_CLASS=GENERAL] [EVENT_SUBCLASS=] [STATUS_CODE=0] [COST_TIME=1057.834] [HOST=127.0.0.1] [CLIENT_IP=127.0.0.1] [USER=root] [DATABASES="[]"] [TABLES="[]"] [SQL_TEXT="select 1"] [ROWS=0] [CONNECTION_ID=3695181836] [CLIENT_PORT=52611] [PID=89967] [COMMAND=Query] [SQL_STATEMENTS=Set] [EXECUTE_PARAMS="[]"] [CURRENT_DB=] [EVENT=COMPLETED]`)
	require.NoError(t, err)
	_, err = logFile.WriteString("\n")
	require.NoError(t, err)

	require.NoError(t, replay.Start(cfg, nil, nil, &backend.BCConfig{}))
	replay.Wait()

	// It should replay 3 commands
	require.EqualValues(t, 3, replay.replayStats.ReplayedCmds.Load())
	require.EqualValues(t, 0, replay.replayStats.PendingCmds.Load())
}
