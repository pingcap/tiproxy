// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"net"
	"strings"

	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/errors"
)

const (
	serviceModeAPIAddr = "127.0.0.1:3080"
	loopbackAPIHost    = "127.0.0.1"
)

// resolveReplayerAPIAddr decides whether the standalone HTTP API should start
// and returns the listen address. CLI mode keeps the API off unless --pprof-addr
// is set. Service mode still needs the API, so an empty address binds loopback.
func resolveReplayerAPIAddr(pprofAddr string, serviceMode bool) (string, bool, error) {
	if pprofAddr == "" {
		if !serviceMode {
			return "", false, nil
		}
		pprofAddr = serviceModeAPIAddr
	}
	addr, err := normalizeAPIListenAddr(pprofAddr)
	if err != nil {
		return "", false, err
	}
	return addr, true, nil
}

// Bind an empty host or localhost to a loopback IP so plaintext listeners
// never depend on how the system resolves localhost.
func normalizeAPIListenAddr(addr string) (string, error) {
	host, port, err := config.SplitAPIListenAddr(addr)
	if err != nil {
		return "", errors.Wrapf(err, "invalid --pprof-addr")
	}
	if host == "" || strings.EqualFold(host, "localhost") {
		host = loopbackAPIHost
	}
	return net.JoinHostPort(host, port), nil
}

func apiListenAddrIsLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// requireHTTPTLSForNonLoopback refuses a plaintext admin API on a non-loopback
// address. Loopback may stay plaintext for local debugging.
func requireHTTPTLSForNonLoopback(addr, certFile, keyFile string) error {
	if apiListenAddrIsLoopback(addr) {
		return nil
	}
	if certFile == "" || keyFile == "" {
		return errors.New("non-loopback --pprof-addr requires --http-cert and --http-key")
	}
	return nil
}
