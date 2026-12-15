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
