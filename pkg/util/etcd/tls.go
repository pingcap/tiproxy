// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package etcd

import (
	"context"
	"crypto/tls"
	"net"

	"github.com/pingcap/tiproxy/lib/util/errors"
	"google.golang.org/grpc/credentials"
)

// reloadingTLSCredentials clones the latest cluster TLS config for each handshake.
// grpc and etcd keep the credentials created with the client, so reloading CA
// files must not depend on mutating a tls.Config that is already in use.
type reloadingTLSCredentials struct {
	getConfig func() *tls.Config
}

func newReloadingTLSCredentials(getConfig func() *tls.Config) credentials.TransportCredentials {
	return &reloadingTLSCredentials{getConfig: getConfig}
}

func (c *reloadingTLSCredentials) ClientHandshake(ctx context.Context, authority string, rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	cfg := c.currentConfig()
	if cfg == nil {
		_ = rawConn.Close()
		return nil, nil, errors.New("cluster TLS is disabled")
	}
	return credentials.NewTLS(cfg).ClientHandshake(ctx, authority, rawConn)
}

func (c *reloadingTLSCredentials) ServerHandshake(rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	_ = rawConn.Close()
	return nil, nil, errors.New("reloading TLS credentials are client-only")
}

func (c *reloadingTLSCredentials) Info() credentials.ProtocolInfo {
	cfg := c.currentConfig()
	if cfg == nil {
		cfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	return credentials.NewTLS(cfg).Info()
}

func (c *reloadingTLSCredentials) Clone() credentials.TransportCredentials {
	return &reloadingTLSCredentials{getConfig: c.getConfig}
}

func (c *reloadingTLSCredentials) OverrideServerName(string) error {
	return nil
}

func (c *reloadingTLSCredentials) currentConfig() *tls.Config {
	if c.getConfig == nil {
		return nil
	}
	cfg := c.getConfig()
	if cfg == nil {
		return nil
	}
	return cfg.Clone()
}
