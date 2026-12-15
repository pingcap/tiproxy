// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"path/filepath"
	"strings"

	"github.com/pingcap/tiproxy/lib/util/errors"
)

// TrafficReplay limits where the admin API may read and write traffic files.
// Request paths stay absolute and must fall under one of AllowedDirs.
type TrafficReplay struct {
	AllowedDirs []string `yaml:"allowed-dirs,omitempty" toml:"allowed-dirs,omitempty" json:"allowed-dirs,omitempty" reloadable:"true"`
}

// Normalize makes each allowed directory a clean absolute path.
// A relative entry is joined onto workdir. An empty list allows no traffic path.
func (r *TrafficReplay) Normalize(workdir string) error {
	if len(r.AllowedDirs) == 0 {
		return nil
	}
	dirs := make([]string, 0, len(r.AllowedDirs))
	for _, dir := range r.AllowedDirs {
		dir = strings.TrimSpace(dir)
		if dir == "" {
			continue
		}
		if strings.Contains(dir, ":") {
			return errors.Wrapf(ErrInvalidConfigValue, "traffic-replay.allowed-dirs must be local directories")
		}
		if !filepath.IsAbs(dir) {
			if workdir == "" {
				return errors.Wrapf(ErrInvalidConfigValue, "traffic-replay.allowed-dirs must be absolute")
			}
			dir = filepath.Join(workdir, dir)
		}
		dirs = append(dirs, filepath.Clean(dir))
	}
	r.AllowedDirs = dirs
	return nil
}
