// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package keepalive

import (
	"testing"
	"time"

	"github.com/pingcap/tiproxy/lib/config"
	"github.com/stretchr/testify/require"
)

func TestLinuxUserTimeoutCoversProbeBudget(t *testing.T) {
	_, healthy, unhealthy := config.DefaultKeepAlive()
	require.Equal(t, 75*time.Second, healthy.Timeout)
	require.Equal(t, 15*time.Second, unhealthy.Timeout)
	require.Equal(t, healthy.Timeout, linuxUserTimeout(healthy))
	require.Equal(t, unhealthy.Timeout, linuxUserTimeout(unhealthy))

	// An old config that followed "timeout ≈ cnt * intvl" still has to send every probe.
	short := healthy
	short.Timeout = 15 * time.Second
	require.Equal(t, 75*time.Second, linuxUserTimeout(short))

	longer := healthy
	longer.Timeout = 2 * time.Minute
	require.Equal(t, 2*time.Minute, linuxUserTimeout(longer))

	// Zero leaves TCP_USER_TIMEOUT unset so the kernel keeps TCP_KEEPCNT.
	unset := healthy
	unset.Timeout = 0
	require.Equal(t, time.Duration(0), linuxUserTimeout(unset))

	disabled := short
	disabled.Enabled = false
	require.Equal(t, 15*time.Second, linuxUserTimeout(disabled))
}
