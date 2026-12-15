// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/pingcap/tiproxy/lib/util/errors"
)

// ErrTrafficPath is returned for an admin traffic API path outside the allowlist.
// The message stays generic so a rejected path cannot be used as a filesystem oracle.
var ErrTrafficPath = errors.New("traffic path must be an absolute path under traffic-replay.allowed-dirs")

// ResolveTrafficPath checks one absolute path against allowed directories.
// An empty field is left empty. The returned path is absolute and symlink-resolved,
// and it stays inside at least one allowed directory.
// Object-store URLs are rejected here because they are not absolute filesystem paths.
func ResolveTrafficPath(allowed []string, raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", nil
	}
	raw = strings.TrimSpace(raw)
	if strings.ContainsRune(raw, 0) || !filepath.IsAbs(raw) {
		return "", ErrTrafficPath
	}
	cleaned := filepath.Clean(raw)
	if !filepath.IsAbs(cleaned) {
		return "", ErrTrafficPath
	}
	resolved, err := resolveExisting(cleaned)
	if err != nil {
		return "", ErrTrafficPath
	}
	if err := withinAllowed(allowed, resolved); err != nil {
		return "", ErrTrafficPath
	}
	return resolved, nil
}

// ResolveTrafficInputs checks a comma-separated list of absolute replay inputs.
// Each path may match a different allowed directory.
func ResolveTrafficInputs(allowed []string, raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", nil
	}
	parts := strings.Split(raw, ",")
	resolved := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return "", ErrTrafficPath
		}
		path, err := ResolveTrafficPath(allowed, part)
		if err != nil {
			return "", err
		}
		// Replay splits Input on ",". A symlink target whose real path contains a comma
		// would be opened as several paths, and those extra paths are not checked again.
		if strings.Contains(path, ",") {
			return "", ErrTrafficPath
		}
		resolved = append(resolved, path)
	}
	return strings.Join(resolved, ","), nil
}

// TrafficPathAllowed reports whether an absolute path stays inside any allowed directory.
func TrafficPathAllowed(allowed []string, path string) error {
	if strings.TrimSpace(path) == "" {
		return ErrTrafficPath
	}
	if err := withinAllowed(allowed, path); err != nil {
		return ErrTrafficPath
	}
	return nil
}

func withinAllowed(allowed []string, candidate string) error {
	if len(allowed) == 0 {
		return ErrTrafficPath
	}
	for _, dir := range allowed {
		dir = strings.TrimSpace(dir)
		if dir == "" || !filepath.IsAbs(dir) {
			continue
		}
		if withinDir(dir, candidate) == nil {
			return nil
		}
	}
	return ErrTrafficPath
}

// withinDir reports whether candidate stays inside root after resolving the
// longest existing path prefix. The file itself may not exist yet.
func withinDir(root, candidate string) error {
	rootReal, err := resolveExisting(root)
	if err != nil {
		return err
	}
	candReal, err := resolveExisting(candidate)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(rootReal, candReal)
	if err != nil {
		return err
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return ErrTrafficPath
	}
	return nil
}

// resolveExisting evaluates symlinks on the longest existing prefix and rejoins
// the not-yet-created suffix. EvalSymlinks alone fails when the leaf does not exist,
// which is the normal case for a new checkpoint or capture directory.
func resolveExisting(path string) (string, error) {
	path = filepath.Clean(path)
	var suffix []string
	cur := path
	for {
		_, err := os.Lstat(cur)
		if err == nil {
			real, evalErr := filepath.EvalSymlinks(cur)
			if evalErr != nil {
				return "", evalErr
			}
			for i := len(suffix) - 1; i >= 0; i-- {
				real = filepath.Join(real, suffix[i])
			}
			return filepath.Clean(real), nil
		}
		if !os.IsNotExist(err) {
			return "", err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return path, nil
		}
		suffix = append(suffix, filepath.Base(cur))
		cur = parent
	}
}
