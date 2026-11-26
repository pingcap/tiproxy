// Copyright 2025 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package memory

import (
	"context"
	"os"
	"path"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/pkg/metrics"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type mockCfgGetter struct {
	cfg *config.Config
}

func (c *mockCfgGetter) GetConfig() *config.Config {
	return c.cfg
}

func TestRecordProfile(t *testing.T) {
	oldMemUsed, oldMemTotal := memory.MemUsed, memory.MemTotal
	defer func() {
		memory.MemUsed = oldMemUsed
		memory.MemTotal = oldMemTotal
	}()

	dir := t.TempDir()
	cfg := &config.Config{}
	cfg.Log.LogFile.Filename = path.Join(dir, "proxy.log")
	cfgGetter := mockCfgGetter{cfg: cfg}
	memory.MemUsed = func() (uint64, error) {
		return 9 * (1 << 30), nil
	}
	memory.MemTotal = func() (uint64, error) {
		return 10 * (1 << 30), nil
	}
	m := NewMemManager(zap.NewNop(), &cfgGetter)
	// The timestamp in file names are in seconds instead of milliseconds, so recording too frequently is useless.
	// Instead, it may overwrite the previous files.
	m.refreshInterval = 100 * time.Millisecond
	m.recordMinInterval = 1200 * time.Millisecond
	m.maxSavedProfiles = 2
	m.Start(context.Background())

	// The profiles are recorded.
	require.Eventually(t, func() bool {
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		prefixes := []string{"heap_", "goroutine_"}
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			for i, prefix := range prefixes {
				if strings.HasPrefix(entry.Name(), prefix) {
					info, err := os.Stat(path.Join(dir, entry.Name()))
					require.NoError(t, err)
					if info.Size() == 0 {
						return false
					}
					prefixes = append(prefixes[:i], prefixes[i+1:]...)
					break
				}
			}
		}
		return len(prefixes) == 0
	}, 3*time.Second, 100*time.Millisecond)

	// The expired profiles are removed.
	time.Sleep(2 * time.Second)
	m.Close()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, m.maxSavedProfiles)
}

func TestShouldRejectNewConn(t *testing.T) {
	oldMemUsed, oldMemTotal := memory.MemUsed, memory.MemTotal
	defer func() {
		memory.MemUsed = oldMemUsed
		memory.MemTotal = oldMemTotal
	}()

	cfg := config.NewConfig()
	cfg.Proxy.HighMemoryUsageRejectThreshold = 0.9
	cfgGetter := mockCfgGetter{cfg: cfg}
	memory.MemUsed = func() (uint64, error) {
		return 9 * (1 << 30), nil
	}
	memory.MemTotal = func() (uint64, error) {
		return 10 * (1 << 30), nil
	}
	m := NewMemManager(zap.NewNop(), &cfgGetter)
	m.refreshInterval = 50 * time.Millisecond
	m.snapshotExpire = 200 * time.Millisecond
	m.Start(context.Background())
	defer m.Close()
	memoryQuota, err := metrics.ReadGauge(metrics.MemoryQuotaGauge)
	require.NoError(t, err)
	require.Equal(t, float64(10*(1<<30)), memoryQuota)

	require.Eventually(t, func() bool {
		reject, snapshot, threshold := m.ShouldRejectNewConn()
		return reject && snapshot.Valid && threshold == 0.9
	}, time.Second, 10*time.Millisecond)
	m.Close()

	cfg.Proxy.HighMemoryUsageRejectThreshold = 0
	reject, _, threshold := m.ShouldRejectNewConn()
	require.False(t, reject)
	require.Zero(t, threshold)

	staleSnapshot := m.LatestUsage()
	staleSnapshot.UpdateTime = time.Now().Add(-m.snapshotExpire - time.Second)
	m.latestUsage.Store(staleSnapshot)
	cfg.Proxy.HighMemoryUsageRejectThreshold = 0.9
	reject, _, threshold = m.ShouldRejectNewConn()
	require.False(t, reject)
	require.Equal(t, 0.9, threshold)
}

func TestShouldRejectNewConnTracksConnBufferMemory(t *testing.T) {
	oldMemUsed, oldMemTotal := memory.MemUsed, memory.MemTotal
	defer func() {
		memory.MemUsed = oldMemUsed
		memory.MemTotal = oldMemTotal
	}()

	cfg := config.NewConfig()
	cfg.Proxy.HighMemoryUsageRejectThreshold = 0.9
	cfgGetter := mockCfgGetter{cfg: cfg}
	var used atomic.Uint64
	used.Store(890)
	beforeGoLimit := debug.SetMemoryLimit(-1)
	defer debug.SetMemoryLimit(beforeGoLimit)
	memory.MemUsed = func() (uint64, error) {
		return used.Load(), nil
	}
	memory.MemTotal = func() (uint64, error) {
		return 1000, nil
	}
	m := NewMemManager(zap.NewNop(), &cfgGetter)
	m.refreshInterval = 50 * time.Millisecond
	m.snapshotExpire = time.Second
	m.Start(context.Background())
	defer m.Close()

	require.Eventually(t, func() bool {
		reject, snapshot, threshold := m.ShouldRejectNewConn()
		return !reject && snapshot.Valid && threshold == 0.9 && snapshot.Used == 890
	}, time.Second, 10*time.Millisecond)

	m.UpdateConnBufferMemory(20)
	reject, snapshot, threshold := m.ShouldRejectNewConn()
	require.True(t, reject)
	require.Equal(t, 0.9, threshold)
	require.Equal(t, uint64(910), snapshot.Used)
	require.InDelta(t, 0.91, snapshot.Usage, 0.0001)

	used.Store(910)
	snapshot, err := m.refreshUsage()
	require.NoError(t, err)
	require.Equal(t, uint64(910), snapshot.Used)
	require.InDelta(t, 0.91, snapshot.Usage, 0.0001)
	reject, snapshot, threshold = m.ShouldRejectNewConn()
	require.True(t, reject)
	require.Equal(t, 0.9, threshold)
	require.Equal(t, uint64(910), snapshot.Used)
	require.InDelta(t, 0.91, snapshot.Usage, 0.0001)

	m.UpdateConnBufferMemory(-20)
	reject, snapshot, threshold = m.ShouldRejectNewConn()
	require.False(t, reject)
	require.Equal(t, 0.9, threshold)
	require.Equal(t, uint64(890), snapshot.Used)
	require.InDelta(t, 0.89, snapshot.Usage, 0.0001)
}

func TestSetGoMemoryLimit(t *testing.T) {
	oldMemUsed, oldMemTotal := memory.MemUsed, memory.MemTotal
	defer func() {
		memory.MemUsed = oldMemUsed
		memory.MemTotal = oldMemTotal
	}()

	const total = uint64(10 << 30)
	memory.MemUsed = func() (uint64, error) {
		return total / 2, nil
	}
	memory.MemTotal = func() (uint64, error) {
		return total, nil
	}
	before := debug.SetMemoryLimit(-1)
	defer debug.SetMemoryLimit(before)
	m := NewMemManager(zap.NewNop(), &mockCfgGetter{cfg: config.NewConfig()})
	m.Start(context.Background())
	require.Equal(t, int64(total)*goMemoryLimitPercent/100, debug.SetMemoryLimit(-1))
	m.Close()
	require.Equal(t, int64(total)*goMemoryLimitPercent/100, debug.SetMemoryLimit(-1))
}
