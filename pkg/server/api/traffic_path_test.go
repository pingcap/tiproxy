// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pingcap/tiproxy/pkg/sqlreplay/replay"
	"github.com/stretchr/testify/require"
)

func TestResolveTrafficPath(t *testing.T) {
	first := t.TempDir()
	second := t.TempDir()
	realFirst, err := filepath.EvalSymlinks(first)
	require.NoError(t, err)
	realSecond, err := filepath.EvalSymlinks(second)
	require.NoError(t, err)
	allowed := []string{first, second}

	got, err := ResolveTrafficPath(allowed, filepath.Join(second, "job", "out"))
	require.NoError(t, err)
	require.Equal(t, filepath.Join(realSecond, "job", "out"), got)

	got, err = ResolveTrafficPath(allowed, filepath.Join(first, "job", "..", "job", "out"))
	require.NoError(t, err)
	require.Equal(t, filepath.Join(realFirst, "job", "out"), got)

	got, err = ResolveTrafficPath(allowed, filepath.Join(first, "10.0.0.1:4000", "job"))
	require.NoError(t, err)
	require.Equal(t, filepath.Join(realFirst, "10.0.0.1:4000", "job"), got)

	// Percent-encoding, '?', and '#' stay lexical. Dynamic replay must not decode them into another directory.
	for _, name := range []string{"%2e%2e/%2e%2e/etc", "job?extra", "job#frag", "my dir/job"} {
		raw := filepath.Join(first, name)
		got, err = ResolveTrafficPath(allowed, raw)
		require.NoError(t, err, raw)
		parent, err := replay.DirForInput(got)
		require.NoError(t, err, raw)
		require.NoError(t, TrafficPathAllowed(allowed, parent), raw)
		require.True(t, strings.HasPrefix(parent, realFirst), "%s opened %s", raw, parent)
	}

	// The directory itself is a valid capture output. Dynamic replay must not walk above it.
	got, err = ResolveTrafficPath(allowed, first)
	require.NoError(t, err)
	require.Equal(t, realFirst, got)
	require.Error(t, TrafficPathAllowed(allowed, filepath.Dir(got)))

	outside := t.TempDir()
	for _, raw := range []string{
		filepath.Join(outside, "traffic"),
		"capture",
		"../etc/passwd",
		filepath.Join(first, "..", "..", "etc", "passwd"),
		"s3://bucket/sql",
		"oss://bucket/sql?access-key=AKIA&secret-access-key=SECRET",
		"http://127.0.0.1/meta",
	} {
		_, err = ResolveTrafficPath(allowed, raw)
		require.Error(t, err, raw)
	}
	_, err = ResolveTrafficPath(nil, filepath.Join(first, "job"))
	require.Error(t, err)

	require.NoError(t, os.Symlink(outside, filepath.Join(first, "escape")))
	_, err = ResolveTrafficPath(allowed, filepath.Join(first, "escape"))
	require.Error(t, err)
	_, err = ResolveTrafficPath(allowed, filepath.Join(first, "escape", "secret"))
	require.Error(t, err)

	inside := filepath.Join(first, "keep")
	require.NoError(t, os.Mkdir(inside, 0o755))
	require.NoError(t, os.Symlink(inside, filepath.Join(first, "in")))
	got, err = ResolveTrafficPath(allowed, filepath.Join(first, "in", "file"))
	require.NoError(t, err)
	realInside, err := filepath.EvalSymlinks(inside)
	require.NoError(t, err)
	require.Equal(t, filepath.Join(realInside, "file"), got)

	resolved, err := ResolveTrafficInputs(allowed, filepath.Join(first, "a")+", "+filepath.Join(second, "b"))
	require.NoError(t, err)
	require.Equal(t, filepath.Join(realFirst, "a")+","+filepath.Join(realSecond, "b"), resolved)
	_, err = ResolveTrafficInputs(allowed, filepath.Join(first, "a")+",s3://bucket/sql")
	require.Error(t, err)
	_, err = ResolveTrafficInputs(allowed, filepath.Join(first, "a")+",")
	require.Error(t, err)

	// A symlink target whose real path contains a comma must not become two inputs.
	commaDir := filepath.Join(first, "a,", "nested")
	require.NoError(t, os.MkdirAll(commaDir, 0o755))
	commaLink := filepath.Join(first, "comma-link")
	require.NoError(t, os.Symlink(commaDir, commaLink))
	_, err = ResolveTrafficInputs(allowed, commaLink)
	require.Error(t, err)

	empty, err := ResolveTrafficPath(allowed, "  ")
	require.NoError(t, err)
	require.Empty(t, empty)

	require.Equal(t, "(rejected url)", trafficPathForLog("s3://key:secret@bucket/sql?token=1"))
	require.Equal(t, filepath.Join(first, "job"), trafficPathForLog(filepath.Join(first, "job")))
}
