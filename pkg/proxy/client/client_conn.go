// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"context"
	"crypto/tls"
	"net"
	"sync/atomic"

	"github.com/pingcap/tiproxy/lib/util/errors"
	"github.com/pingcap/tiproxy/pkg/metrics"
	"github.com/pingcap/tiproxy/pkg/proxy/backend"
	pnet "github.com/pingcap/tiproxy/pkg/proxy/net"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/capture"
	"go.uber.org/zap"
)

type ClientConnection struct {
	logger            *zap.Logger
	frontendTLSConfig *tls.Config   // the TLS config to connect to clients.
	backendTLSConfig  *tls.Config   // the TLS config to connect to TiDB server.
	pkt               pnet.PacketIO // a helper to read and write data in packet format.
	connMgr           *backend.BackendConnManager
	// estimatedMem is the buffer memory charged when the connection was accepted.
	estimatedMem int64
	// memCharged is cleared when that charge is returned to connMemory.
	memCharged atomic.Bool
}

func NewClientConnection(logger *zap.Logger, conn net.Conn, frontendTLSConfig *tls.Config, backendTLSConfig *tls.Config,
	hsHandler backend.HandshakeHandler, cpt capture.Capture, connID uint64, addr string, bcConfig *backend.BCConfig, m backend.Meter) *ClientConnection {
	bemgr := backend.NewBackendConnManager(logger.Named("be"), hsHandler, cpt, connID, bcConfig, m)
	bemgr.SetValue(backend.ConnContextKeyConnAddr, addr)
	opts := make([]pnet.PacketIOption, 0, 2)
	opts = append(opts, pnet.WithWrapError(backend.ErrClientConn))
	if bcConfig.ProxyProtocol {
		opts = append(opts, pnet.WithProxy)
	}
	pkt := pnet.NewPacketIO(conn, logger, bcConfig.ConnBufferSize, opts...)
	cc := &ClientConnection{
		logger:            logger,
		frontendTLSConfig: frontendTLSConfig,
		backendTLSConfig:  backendTLSConfig,
		pkt:               pkt,
		connMgr:           bemgr,
		estimatedMem:      estimatedConnMem(bcConfig.ConnBufferSize),
	}
	cc.memCharged.Store(true)
	return cc
}

// EstimatedMem returns the buffer memory recorded for this connection at accept time.
func (cc *ClientConnection) EstimatedMem() int64 {
	if cc == nil {
		return 0
	}
	return cc.estimatedMem
}

// ReleaseEstimatedMem returns the accept-time charge once.
// Idle shedding and connection teardown both return it, and only the first call does.
func (cc *ClientConnection) ReleaseEstimatedMem() int64 {
	if cc == nil || !cc.memCharged.CompareAndSwap(true, false) {
		return 0
	}
	return cc.estimatedMem
}

func estimatedConnMem(bufferSize int) int64 {
	if bufferSize == 0 {
		bufferSize = pnet.DefaultConnBufferSize
	}
	// Read buffer + write buffer. This is the same charge applied to MemManager.
	return int64(bufferSize) * 2
}

func (cc *ClientConnection) Run(ctx context.Context) {
	var err error
	var msg string

	if err = cc.connMgr.Connect(ctx, cc.pkt, cc.frontendTLSConfig, cc.backendTLSConfig, "", "", ""); err != nil {
		msg = "new connection failed"
		goto clean
	}
	cc.logger.Debug("connected to backend", cc.connMgr.ConnInfo()...)
	if err = cc.processMsg(ctx); err != nil {
		msg = "fails to relay the connection"
		goto clean
	}

clean:
	src := cc.connMgr.QuitSource()
	if !src.Normal() {
		fields := cc.connMgr.ConnInfo()
		fields = append(fields, zap.Stringer("quit_source", src), zap.Error(err))
		cc.logger.Warn(msg, fields...)
	}
	metrics.DisConnCounter.WithLabelValues(src.String()).Inc()
}

func (cc *ClientConnection) processMsg(ctx context.Context) error {
	for {
		cc.pkt.ResetSequence()
		cmd, err := cc.connMgr.ExecuteCmd(ctx)
		if err != nil && !pnet.IsMySQLError(err) {
			return err
		}
		if cmd == pnet.ComQuit {
			return nil
		}
	}
}

func (cc *ClientConnection) GracefulClose() {
	cc.connMgr.GracefulClose()
}

// TryGracefulClose requests a graceful close without blocking.
func (cc *ClientConnection) TryGracefulClose() bool {
	if cc == nil || cc.connMgr == nil {
		return false
	}
	return cc.connMgr.TryGracefulClose()
}

// InTxn reports whether the session is in a transaction.
func (cc *ClientConnection) InTxn() bool {
	if cc == nil || cc.connMgr == nil {
		return true
	}
	return cc.connMgr.InTxn()
}

// CheckBackend applies backend health policy and probes an idle backend connection when due.
func (cc *ClientConnection) CheckBackend() {
	cc.connMgr.CheckBackend()
}

func (cc *ClientConnection) Close() error {
	return errors.Collect(ErrCloseConn, cc.pkt.Close(), cc.connMgr.Close())
}
