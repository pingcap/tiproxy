// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package net

import (
	"bytes"
	"net"
	"sync/atomic"

	"github.com/pingcap/tiproxy/lib/util/errors"
	"github.com/pingcap/tiproxy/pkg/proxy/proxyprotocol"
	"github.com/pingcap/tiproxy/pkg/util/netutil"
	"go.uber.org/zap"
)

func (p *packetIO) EnableProxyClient(proxy *proxyprotocol.Proxy) {
	p.readWriter = newProxyClient(p.readWriter, proxy)
}

func (p *packetIO) EnableProxyServer() {
	p.readWriter = newProxyServer(p.readWriter, p.proxyNetworks, p.logger)
}

// Proxy returned parsed proxy header from clients if any.
func (p *packetIO) Proxy() *proxyprotocol.Proxy {
	return p.readWriter.Proxy()
}

var _ packetReadWriter = (*proxyReadWriter)(nil)

type proxyReadWriter struct {
	packetReadWriter
	logger      *zap.Logger
	allowedNets []*net.IPNet
	proxyInited atomic.Bool
	proxy       *proxyprotocol.Proxy
	addr        net.Addr
	client      bool
}

func newProxyClient(rw packetReadWriter, proxy *proxyprotocol.Proxy) *proxyReadWriter {
	prw := &proxyReadWriter{
		packetReadWriter: rw,
		proxy:            proxy,
		client:           true,
	}
	return prw
}

func newProxyServer(rw packetReadWriter, allowedNets []*net.IPNet, lg *zap.Logger) *proxyReadWriter {
	prw := &proxyReadWriter{
		packetReadWriter: rw,
		logger:           lg,
		allowedNets:      allowedNets,
		client:           false,
	}
	return prw
}

func (prw *proxyReadWriter) Read(b []byte) (int, error) {
	if err := prw.readProxy(); err != nil {
		return 0, err
	}
	return prw.packetReadWriter.Read(b)
}

func (prw *proxyReadWriter) readProxy() error {
	// probe proxy V2
	if !prw.client && !prw.proxyInited.Load() {
		// We don't know whether the client has enabled proxy protocol.
		// If it doesn't, reading data of len(MagicV2) may block forever.
		header, err := prw.packetReadWriter.Peek(4)
		if err != nil {
			return errors.Wrap(err, ErrReadConn)
		}
		if bytes.Equal(header[:], proxyprotocol.MagicV2[:4]) {
			// The address inside the header is unauthenticated. Rejecting here also keeps
			// the PROXY magic from being read later as a MySQL packet length.
			if !prw.headerFromTrustedPeer() {
				if prw.logger != nil {
					prw.logger.Warn("reject PROXY protocol header from untrusted peer",
						zap.Stringer("peer", prw.ProxyAddr()))
				}
				return errors.Wrap(ErrUntrustedProxyProtocol, ErrReadConn)
			}
			proxyHeader, err := prw.parseProxyV2()
			if err != nil {
				return errors.Wrap(err, ErrReadConn)
			}
			if proxyHeader != nil {
				prw.proxy = proxyHeader
			}
		}
		prw.proxyInited.Store(true)
	}
	return nil
}

func (prw *proxyReadWriter) Peek(n int) ([]byte, error) {
	if err := prw.readProxy(); err != nil {
		return nil, err
	}
	return prw.packetReadWriter.Peek(n)
}

func (prw *proxyReadWriter) Write(p []byte) (n int, err error) {
	if err := prw.writeProxy(); err != nil {
		return 0, err
	}
	return prw.packetReadWriter.Write(p)
}

func (prw *proxyReadWriter) writeProxy() error {
	// The proxy header should be written at the beginning of connection, before any write operations.
	if !prw.client || prw.proxyInited.Load() {
		return nil
	}
	buf, err := prw.proxy.ToBytes()
	if err != nil {
		return errors.Wrap(err, ErrWriteConn)
	}
	if _, err := prw.packetReadWriter.Write(buf); err != nil {
		return errors.Wrap(err, ErrWriteConn)
	}
	// according to the spec, we better flush to avoid server hanging
	if err := prw.packetReadWriter.Flush(); err != nil {
		return err
	}
	prw.proxyInited.Store(true)
	return nil
}

func (prw *proxyReadWriter) DirectWrite(p []byte) (n int, err error) {
	if err := prw.writeProxy(); err != nil {
		return 0, err
	}
	return prw.packetReadWriter.DirectWrite(p)
}

func (prw *proxyReadWriter) headerFromTrustedPeer() bool {
	if len(prw.allowedNets) == 0 {
		return true
	}
	ip, err := netutil.NetAddr2IP(prw.ProxyAddr())
	if err != nil {
		return false
	}
	ok, err := netutil.CIDRContainsIP(prw.allowedNets, ip)
	return err == nil && ok
}

func (prw *proxyReadWriter) parseProxyV2() (*proxyprotocol.Proxy, error) {
	rem, err := prw.packetReadWriter.Peek(len(proxyprotocol.MagicV2))
	if err != nil {
		return nil, errors.WithStack(errors.Wrap(err, ErrReadConn))
	}
	if !bytes.Equal(rem, proxyprotocol.MagicV2) {
		return nil, nil
	}

	// yes, it is proxyV2
	_, err = prw.packetReadWriter.Discard(len(proxyprotocol.MagicV2))
	if err != nil {
		return nil, errors.WithStack(errors.Wrap(err, ErrReadConn))
	}

	m, _, err := proxyprotocol.ParseProxyV2(prw.packetReadWriter)
	if err == nil {
		// set RemoteAddr in case of proxy.
		prw.addr = m.SrcAddress
	}
	return m, err
}

func (prw *proxyReadWriter) RemoteAddr() net.Addr {
	if prw.addr != nil {
		return prw.addr
	}
	return prw.packetReadWriter.RemoteAddr()
}

func (prw *proxyReadWriter) Proxy() *proxyprotocol.Proxy {
	return prw.proxy
}

func (prw *proxyReadWriter) ProxyAddr() net.Addr {
	return prw.packetReadWriter.RemoteAddr()
}
