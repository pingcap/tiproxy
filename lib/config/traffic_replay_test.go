// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTrafficReplayAllowedDirs(t *testing.T) {
	cfg := NewConfig()
	require.False(t, cfg.EnableTrafficReplay)
	require.NoError(t, cfg.Check())
	require.Empty(t, cfg.TrafficReplay.AllowedDirs)

	cfg.TrafficReplay.AllowedDirs = []string{" captures ", "/data/replay", ""}
	require.NoError(t, cfg.Check())
	require.Equal(t, []string{filepath.Join(cfg.Workdir, "captures"), "/data/replay"}, cfg.TrafficReplay.AllowedDirs)

	cfg.TrafficReplay.AllowedDirs = []string{"s3://bucket/prefix"}
	require.Error(t, cfg.Check())

	cloned := cfg.Clone()
	cloned.TrafficReplay.AllowedDirs[0] = "changed"
	require.NotEqual(t, cfg.TrafficReplay.AllowedDirs[0], cloned.TrafficReplay.AllowedDirs[0])
}

func TestTrafficReplayRelativeAllowedDirIsAbsolute(t *testing.T) {
	cfg := NewConfig()
	cfg.Workdir = "work"
	cfg.TrafficReplay.AllowedDirs = []string{"captures"}
	require.NoError(t, cfg.Check())
	abs, err := filepath.Abs(filepath.Join("work", "captures"))
	require.NoError(t, err)
	require.Equal(t, []string{abs}, cfg.TrafficReplay.AllowedDirs)

	require.NoError(t, cfg.Check())
	require.Equal(t, []string{abs}, cfg.TrafficReplay.AllowedDirs)
}
