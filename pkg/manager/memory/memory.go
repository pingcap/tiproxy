// Copyright 2025 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package memory

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/tidb/pkg/util/cgroup"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/pkg/metrics"
	"github.com/pingcap/tiproxy/pkg/util/waitgroup"
	"go.uber.org/zap"
)

const (
	// Refresh the memory usage every 5 seconds.
	refreshInterval = 5 * time.Second
	// No need to record too frequently.
	recordMinInterval = 5 * time.Minute
	// Record the profiles when the memory usage is higher than 60%.
	alarmThreshold = 0.6
	// Remove the oldest profiles when the number of profiles exceeds this limit.
	maxSavedProfiles = 20
	// Fail open if the latest sampled usage is too old.
	snapshotExpireInterval = 3 * refreshInterval
	// Fraction of the cgroup limit passed to debug.SetMemoryLimit.
	// GOGC=100 waits until the live heap doubles, so the next GC goal can sit
	// above the cgroup limit and garbage from existing connections is not
	// collected before OOM. 80% makes the runtime collect earlier and still
	// leaves room for memory that Go does not count.
	goMemoryLimitPercent = 80
)

// The TiDB hook also detects limits on non-containerized systemd services.
// It changes process-wide memory readers, so initialize it only once at startup.
var initMemoryHook = sync.OnceValues(func() (uint64, error) {
	if err := memory.InitMemoryHook(); err != nil {
		return 0, err
	}
	return cgroup.GetMemoryLimit()
})

type UsageSnapshot struct {
	Used       uint64
	Limit      uint64
	Usage      float64
	UpdateTime time.Time
	Valid      bool
}

// MemManager is a manager for memory usage.
// Although the continuous profiling collects profiles periodically, when TiProxy runs in the replayer mode,
// the profiles are not collected.
type MemManager struct {
	lg                *zap.Logger
	cancel            context.CancelFunc
	wg                waitgroup.WaitGroup
	cfgGetter         config.ConfigGetter
	savedProfileNames []string
	lastRecordTime    time.Time
	refreshInterval   time.Duration // used for test
	recordMinInterval time.Duration // used for test
	maxSavedProfiles  int           // used for test
	snapshotExpire    time.Duration // used for test
	memoryLimit       uint64
	latestUsage       atomic.Value
	// connBufferMemDelta tracks the estimated buffer memory change since the latest refreshUsage.
	connBufferMemDelta atomic.Int64
}

func NewMemManager(lg *zap.Logger, cfgGetter config.ConfigGetter) *MemManager {
	mgr := &MemManager{
		lg:                lg,
		cfgGetter:         cfgGetter,
		refreshInterval:   refreshInterval,
		recordMinInterval: recordMinInterval,
		maxSavedProfiles:  maxSavedProfiles,
		snapshotExpire:    snapshotExpireInterval,
	}
	mgr.latestUsage.Store(UsageSnapshot{})
	return mgr
}

func (m *MemManager) Start(ctx context.Context) {
	cgroupLimit, err := initMemoryHook()
	if err != nil {
		m.lg.Warn("initialize cgroup memory detection failed", zap.Error(err))
	}
	// Call the memory.MemTotal and memory.MemUsed in TiDB repo because they have considered cgroup.
	limit, err := memory.MemTotal()
	if err != nil || limit == 0 {
		m.lg.Warn("get memory limit failed", zap.Uint64("limit", limit), zap.Error(err))
		return
	}
	// InitMemoryHook switches readers, but MemTotal may still cache the host
	// capacity for a minute. Apply the cgroup limit directly on the first sample.
	if cgroupLimit > 0 {
		limit = min(limit, cgroupLimit)
	}
	m.memoryLimit = limit
	metrics.MemoryQuotaGauge.Set(float64(limit))
	m.setGoMemoryLimit()
	if _, err = m.refreshUsage(); err != nil {
		return
	}
	childCtx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.wg.RunWithRecover(func() {
		m.refreshLoop(childCtx)
	}, nil, m.lg)
}

func (m *MemManager) setGoMemoryLimit() {
	goLimit := int64(m.memoryLimit) * goMemoryLimitPercent / 100
	if goLimit <= 0 || goLimit >= debug.SetMemoryLimit(-1) {
		return
	}
	debug.SetMemoryLimit(goLimit)
	m.lg.Info("set go memory limit", zap.Uint64("cgroup_limit", m.memoryLimit), zap.Int64("go_memory_limit", goLimit))
}

func (m *MemManager) refreshLoop(ctx context.Context) {
	ticker := time.NewTicker(m.refreshInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.refreshAndAlarm()
		}
	}
}

func (m *MemManager) refreshAndAlarm() {
	snapshot, err := m.refreshUsage()
	if err != nil || !snapshot.Valid {
		return
	}
	if snapshot.Usage < alarmThreshold {
		return
	}
	if time.Since(m.lastRecordTime) < m.recordMinInterval {
		return
	}
	// The filename is hot-reloadable.
	cfg := m.cfgGetter.GetConfig()
	if cfg == nil {
		return
	}
	logPath := cfg.Log.LogFile.Filename
	if logPath == "" {
		return
	}
	recordDir := filepath.Dir(logPath)

	m.lastRecordTime = snapshot.UpdateTime
	m.lg.Warn("memory usage alarm", zap.Uint64("limit", snapshot.Limit), zap.Uint64("used", snapshot.Used), zap.Float64("usage", snapshot.Usage))
	now := time.Now().Format(time.RFC3339)
	m.recordHeap(filepath.Join(recordDir, "heap_"+now))
	m.recordGoroutine(filepath.Join(recordDir, "goroutine_"+now))
	m.rmExpiredProfiles()
}

func (m *MemManager) refreshUsage() (UsageSnapshot, error) {
	if m.memoryLimit == 0 {
		return UsageSnapshot{}, nil
	}
	used, err := memory.MemUsed()
	if err != nil || used == 0 {
		m.lg.Warn("get used memory failed", zap.Uint64("used", used), zap.Error(err))
		return UsageSnapshot{}, err
	}
	// Start a new delta window from this sampled snapshot. Later connection create/close
	// events only adjust the in-memory estimate relative to this refresh result.
	m.connBufferMemDelta.Swap(0)
	snapshot := UsageSnapshot{
		Used:       used,
		Limit:      m.memoryLimit,
		Usage:      float64(used) / float64(m.memoryLimit),
		UpdateTime: time.Now(),
		Valid:      true,
	}
	m.latestUsage.Store(snapshot)
	return snapshot, nil
}

func (m *MemManager) LatestUsage() UsageSnapshot {
	snapshot, _ := m.latestUsage.Load().(UsageSnapshot)
	return snapshot
}

// MemoryToRelease returns how many bytes to release so estimated usage is no longer
// above (1+rejectThreshold)/2. Zero means nothing needs to be released.
// Only the proxy monitor goroutine calls this.
func (m *MemManager) MemoryToRelease() int64 {
	if m == nil {
		return 0
	}
	snapshot := m.LatestUsage()
	if !snapshot.Valid || snapshot.Limit == 0 || time.Since(snapshot.UpdateTime) > m.snapshotExpire {
		return 0
	}
	// 0 disables memory admission. Do not close connections either.
	rejectThreshold := m.highMemoryRejectThreshold()
	if rejectThreshold == 0 {
		return 0
	}
	adjusted := m.adjustUsageByConnBuffer(snapshot)
	keep := float64(snapshot.Limit) * (1 + rejectThreshold) / 2
	if float64(adjusted.Used) <= keep {
		return 0
	}
	return int64(float64(adjusted.Used) - keep)
}

func (m *MemManager) highMemoryRejectThreshold() float64 {
	if m == nil || m.cfgGetter == nil {
		return 0
	}
	cfg := m.cfgGetter.GetConfig()
	if cfg == nil {
		return 0
	}
	return cfg.Proxy.HighMemoryUsageRejectThreshold
}

func (m *MemManager) UpdateConnBufferMemory(delta int64) {
	if m == nil || delta == 0 {
		return
	}
	m.connBufferMemDelta.Add(delta)
}

// adjustUsageByConnBuffer applies the connection buffer delta accumulated after the
// latest refreshUsage, so ShouldRejectNewConn can react before the next memory sample.
func (m *MemManager) adjustUsageByConnBuffer(snapshot UsageSnapshot) UsageSnapshot {
	delta := m.connBufferMemDelta.Load()
	if delta == 0 {
		return snapshot
	}
	if delta > 0 {
		snapshot.Used += uint64(delta)
	} else {
		released := uint64(-delta)
		if released >= snapshot.Used {
			snapshot.Used = 0
		} else {
			snapshot.Used -= released
		}
	}
	if snapshot.Limit > 0 {
		snapshot.Usage = float64(snapshot.Used) / float64(snapshot.Limit)
	}
	return snapshot
}

func (m *MemManager) ShouldRejectNewConn() (bool, UsageSnapshot, float64) {
	threshold := m.highMemoryRejectThreshold()
	if threshold == 0 {
		return false, UsageSnapshot{}, 0
	}
	snapshot := m.LatestUsage()
	if !snapshot.Valid || time.Since(snapshot.UpdateTime) > m.snapshotExpire {
		return false, snapshot, threshold
	}
	snapshot = m.adjustUsageByConnBuffer(snapshot)
	return snapshot.Usage >= threshold, snapshot, threshold
}

func (m *MemManager) recordHeap(fileName string) {
	f, err := os.Create(fileName)
	if err != nil {
		m.lg.Error("failed to create heap profile file", zap.Error(err))
		return
	}
	defer f.Close()
	p := pprof.Lookup("heap")
	if err = p.WriteTo(f, 0); err != nil {
		m.lg.Error("failed to write heap profile file", zap.Error(err))
	}
	m.savedProfileNames = append(m.savedProfileNames, fileName)
}

func (m *MemManager) recordGoroutine(fileName string) {
	buf := make([]byte, 1<<26) // 64MB buffer
	n := runtime.Stack(buf, true)
	if n >= len(buf) {
		m.lg.Warn("goroutine stack trace is too large, truncating", zap.Int("size", n))
	}
	//nolint: gosec
	if err := os.WriteFile(fileName, buf[:n], 0644); err != nil {
		m.lg.Error("failed to write goroutine profile file", zap.Error(err))
	}
	m.savedProfileNames = append(m.savedProfileNames, fileName)
}

func (m *MemManager) rmExpiredProfiles() {
	for len(m.savedProfileNames) > m.maxSavedProfiles {
		if err := os.Remove(m.savedProfileNames[0]); err != nil {
			m.lg.Warn("failed to remove expired profile file", zap.String("file", m.savedProfileNames[0]), zap.Error(err))
		}
		copy(m.savedProfileNames[0:], m.savedProfileNames[1:])
		m.savedProfileNames = m.savedProfileNames[:len(m.savedProfileNames)-1]
	}
}

func (m *MemManager) Close() {
	if m.cancel != nil {
		m.cancel()
	}
	m.wg.Wait()
}
