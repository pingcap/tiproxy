// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestResolveReplayPassword(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "password")
	require.NoError(t, os.WriteFile(path, []byte("from-file\n"), 0o600))

	cmd := &cobra.Command{Use: "replayer"}
	cmd.Flags().String("password", "", "")
	cmd.Flags().String("password-file", "", "")

	t.Setenv(replayPasswordEnv, "")
	got, err := resolveReplayPassword(cmd, "", "")
	require.NoError(t, err)
	require.Empty(t, got)

	t.Setenv(replayPasswordEnv, "from-env")
	got, err = resolveReplayPassword(cmd, "", "")
	require.NoError(t, err)
	require.Equal(t, "from-env", got)

	require.NoError(t, cmd.Flags().Set("password-file", path))
	got, err = resolveReplayPassword(cmd, "", path)
	require.NoError(t, err)
	require.Equal(t, "from-file", got)

	require.NoError(t, cmd.Flags().Set("password", "from-argv"))
	_, err = resolveReplayPassword(cmd, "from-argv", path)
	require.ErrorContains(t, err, "only one of --password and --password-file")
}

func TestRedactPasswordFromArgs(t *testing.T) {
	args := []string{"replayer", "--password", "sentinel-secret", "--input", "/tmp/traffic"}
	redactPasswordFromArgs(args)
	require.Equal(t, []string{"replayer", "--password", "xxxxx", "--input", "/tmp/traffic"}, args)

	args = []string{"replayer", "--password=sentinel-secret", "--password-file", "/tmp/password"}
	redactPasswordFromArgs(args)
	require.Equal(t, []string{"replayer", "--password=xxxxx", "--password-file", "/tmp/password"}, args)

	args = []string{"replayer", "--username", "--password", "--password", "sentinel-secret", "--service-mode"}
	redactPasswordFromArgs(args)
	require.Equal(t, []string{"replayer", "--username", "--password", "xxxxx", "xxxxx", "--service-mode"}, args)
}
