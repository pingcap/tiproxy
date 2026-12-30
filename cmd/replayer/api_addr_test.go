// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestResolveReplayerAPIAddr(t *testing.T) {
	addr, enabled, err := resolveReplayerAPIAddr("", false)
	require.NoError(t, err)
	require.False(t, enabled)
	require.Empty(t, addr)

	addr, enabled, err = resolveReplayerAPIAddr("", true)
	require.NoError(t, err)
	require.True(t, enabled)
	require.Equal(t, "127.0.0.1:3080", addr)

	addr, enabled, err = resolveReplayerAPIAddr(":6060", false)
	require.NoError(t, err)
	require.True(t, enabled)
	require.Equal(t, "127.0.0.1:6060", addr)

	addr, enabled, err = resolveReplayerAPIAddr("127.0.0.1:6060", false)
	require.NoError(t, err)
	require.True(t, enabled)
	require.Equal(t, "127.0.0.1:6060", addr)

	addr, enabled, err = resolveReplayerAPIAddr("Localhost:6060", false)
	require.NoError(t, err)
	require.True(t, enabled)
	require.Equal(t, "127.0.0.1:6060", addr)

	_, _, err = resolveReplayerAPIAddr("6060", false)
	require.Error(t, err)
}

func TestRequireHTTPTLSForNonLoopback(t *testing.T) {
	require.NoError(t, requireHTTPTLSForNonLoopback("127.0.0.1:3080", "", ""))
	require.NoError(t, requireHTTPTLSForNonLoopback("[::1]:3080", "", ""))
	require.EqualError(t, requireHTTPTLSForNonLoopback("0.0.0.0:3080", "", ""), "non-loopback --pprof-addr requires --http-cert and --http-key")
	require.EqualError(t, requireHTTPTLSForNonLoopback("192.0.2.1:3080", "server.crt", ""), "non-loopback --pprof-addr requires --http-cert and --http-key")
	require.NoError(t, requireHTTPTLSForNonLoopback("0.0.0.0:3080", "server.crt", "server.key"))
}
