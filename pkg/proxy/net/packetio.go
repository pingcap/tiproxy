// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

// The MIT License (MIT)
//
// Copyright (c) 2014 wandoulabs
// Copyright (c) 2014 siddontang
//
// Permission is hereby granted, free of charge, to any person obtaining a copy of
// this software and associated documentation files (the "Software"), to deal in
// the Software without restriction, including without limitation the rights to
// use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of
// the Software, and to permit persons to whom the Software is furnished to do so,
// subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.

// Copyright 2013 The Go-MySQL-Driver Authors. All rights reserved.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package net

import (
	"crypto/tls"
	"io"
	"net"
	"sync"
	"time"

	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/errors"
	"github.com/pingcap/tiproxy/pkg/proxy/keepalive"
	"github.com/pingcap/tiproxy/pkg/proxy/peeractive"
	"github.com/pingcap/tiproxy/pkg/proxy/proxyprotocol"
	"github.com/pingcap/tiproxy/pkg/util/bufio"
	"go.uber.org/zap"
)

var (
	ErrInvalidSequence = errors.New("invalid sequence")
)

var (
	readerPool sync.Pool
	writerPool sync.Pool
)

const (
	DefaultConnBufferSize = 32 * 1024
)

// normalizeConnBufferSize keeps 0 as "use the default", so every caller in the
// packet/TLS stack derives buffer sizes from the same effective value.
func normalizeConnBufferSize(bufferSize int) int {
	if bufferSize == 0 {
		return DefaultConnBufferSize
	}
	return bufferSize
}

type rwStatus int

const (
	rwNone rwStatus = iota
	rwRead
	rwWrite
)

// packetReadWriter acts like a net.Conn with read and write buffer.
type packetReadWriter interface {
	net.Conn
	// Peek / Discard / Flush are implemented by bufio.ReadWriter.
	Peek(n int) ([]byte, error)
	Discard(n int) (int, error)
	Flush() error
	DirectWrite(p []byte) (int, error)
	ReadFrom(r io.Reader) (int64, error)
	Proxy() *proxyprotocol.Proxy
	ProxyAddr() net.Addr
	TLSConnectionState() tls.ConnectionState
	InBytes() uint64
	OutBytes() uint64
	SetSequence(uint8)
	Sequence() uint8
	// ResetSequence is called before executing a command.
	ResetSequence()
	// BeginRW is called before reading or writing packets.
	BeginRW(status rwStatus)
}

var _ packetReadWriter = (*basicReadWriter)(nil)

// basicReadWriter is used for raw connections.
type basicReadWriter struct {
	net.Conn
	*bufio.ReadWriter
	inBytes  uint64
	outBytes uint64
	sequence uint8
	pooled   bool
}

func getPooledReader(conn net.Conn, size int) *bufio.Reader {
	if v := readerPool.Get(); v != nil {
		if r := v.(*bufio.Reader); r.Size() == size {
			r.Reset(conn)
			return r
		}
	}
	return bufio.NewReaderSize(conn, size)
}

func getPooledWriter(conn net.Conn, size int) *bufio.Writer {
	if v := writerPool.Get(); v != nil {
		if w := v.(*bufio.Writer); w.Size() == size {
			w.Reset(conn)
			return w
		}
	}
	return bufio.NewWriterSize(conn, size)
}

func newBasicReadWriter(conn net.Conn, bufferSize int) *basicReadWriter {
	bufferSize = normalizeConnBufferSize(bufferSize)
	return &basicReadWriter{
		Conn:       conn,
		ReadWriter: bufio.NewReadWriter(getPooledReader(conn, bufferSize), getPooledWriter(conn, bufferSize)),
		pooled:     true,
	}
}

func (brw *basicReadWriter) Read(b []byte) (n int, err error) {
	n, err = brw.ReadWriter.Read(b)
	brw.inBytes += uint64(n)
	return n, errors.WithStack(err)
}

func (brw *basicReadWriter) Write(p []byte) (int, error) {
	n, err := brw.ReadWriter.Write(p)
	brw.outBytes += uint64(n)
	return n, errors.WithStack(err)
}

func (brw *basicReadWriter) ReadFrom(r io.Reader) (int64, error) {
	n, err := brw.ReadWriter.ReadFrom(r)
	brw.outBytes += uint64(n)
	return n, errors.WithStack(err)
}

func (brw *basicReadWriter) DirectWrite(p []byte) (int, error) {
	n, err := brw.Conn.Write(p)
	brw.outBytes += uint64(n)
	return n, errors.WithStack(err)
}

func (brw *basicReadWriter) SetSequence(sequence uint8) {
	brw.sequence = sequence
}

func (brw *basicReadWriter) Sequence() uint8 {
	return brw.sequence
}

func (brw *basicReadWriter) Proxy() *proxyprotocol.Proxy {
	return nil
}

func (brw *basicReadWriter) ProxyAddr() net.Addr {
	return brw.RemoteAddr()
}

func (brw *basicReadWriter) InBytes() uint64 {
	return brw.inBytes
}

func (brw *basicReadWriter) OutBytes() uint64 {
	return brw.outBytes
}

func (brw *basicReadWriter) BeginRW(rwStatus) {
}

func (brw *basicReadWriter) ResetSequence() {
	brw.sequence = 0
}

func (brw *basicReadWriter) Free() {
	if brw.pooled {
		brw.pooled = false
		brw.ReadWriter.Reader.Reset(nil)
		brw.ReadWriter.Writer.Reset(nil)
		readerPool.Put(brw.ReadWriter.Reader)
		writerPool.Put(brw.ReadWriter.Writer)
	}
}

func (brw *basicReadWriter) Close() error {
	err := brw.Conn.Close()
	brw.Free()
	return err
}

func (brw *basicReadWriter) TLSConnectionState() tls.ConnectionState {
	return tls.ConnectionState{}
}

// ReadFull is used to replace io.ReadFull to erase boundary check, function calls and interface conversion.
// It is a hot path when many rows are returned.
func ReadFull(prw packetReadWriter, b []byte) error {
	m := len(b)
	for n := 0; n < m; {
		nn, err := prw.Read(b[n:])
		if err != nil {
			return err
		}
		n += nn
	}
	return nil
}

type PacketIO interface {
	ApplyOpts(opts ...PacketIOption)
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	ResetSequence()
	GetSequence() uint8
	ReadPacket() (data []byte, err error)
	WritePacket(data []byte, flush bool) (err error)
	// PeekPacketFirstByte reads only the first physical packet header plus the
	// command byte. Callers use it to choose a forwarding path without materializing
	// the whole logical MySQL packet.
	PeekPacketFirstByte() (firstByte byte, firstPktLen int, err error)
	// ForwardPacketTo forwards one logical MySQL packet as physical packets.
	// It preserves packet boundaries and avoids allocating a single []byte for
	// a large multi-packet command. When captureLimit is 0, the returned []byte
	// is always nil. When captureLimit is greater than 0, the returned slice holds
	// the full logical payload if its size does not exceed captureLimit; otherwise
	// it holds the first captureLimit bytes only. Callers that pass max+1 as
	// captureLimit treat len(result)==captureLimit as overflow when valid payloads
	// are at most max bytes.
	ForwardPacketTo(destIO PacketIO, captureLimit int) (data []byte, err error)
	ForwardUntil(dest PacketIO, isEnd func(firstByte byte, firstPktLen int) (end, needData bool),
		process func(response []byte) error) error
	InBytes() uint64
	OutBytes() uint64
	InPackets() uint64
	OutPackets() uint64
	Flush() error
	SetKeepalive(cfg config.KeepAlive) error
	LastKeepAlive() config.KeepAlive
	// WatchPeerDisconnect registers onClose unless watching has already been stopped.
	// poller is the server watcher carried by BackendConnManager. A nil poller does nothing.
	// onClose receives the platform notification. Linux supplies the epoll event mask.
	// kqueue also supplies the socket error when the kernel puts one in the event.
	// It is safe to call concurrently with UnwatchPeerDisconnect, Abort, or Close.
	WatchPeerDisconnect(poller *peeractive.Poller, onClose func(peeractive.PeerClose))
	// UnwatchPeerDisconnect removes the watch and prevents any later registration.
	UnwatchPeerDisconnect()
	// Abort closes the raw TCP connection without sending a TLS close_notify.
	Abort() error
	GracefulClose() error
	Close() error

	// proxy protocol
	EnableProxyClient(proxy *proxyprotocol.Proxy)
	EnableProxyServer()
	Proxy() *proxyprotocol.Proxy
	ProxyAddr() net.Addr

	// tls
	ServerTLSHandshake(tlsConfig *tls.Config) (tls.ConnectionState, error)
	ClientTLSHandshake(tlsConfig *tls.Config) error
	TLSConnectionState() tls.ConnectionState

	// compression
	SetCompressionAlgorithm(algorithm CompressAlgorithm, zstdLevel int) error
}

// PacketIO is a helper to read and write sql and proxy protocol.
type packetIO struct {
	// keepAliveMu covers lastKeepAlive and the setsockopt below it.
	// The shared backend monitor may set keepalive without processLock.
	keepAliveMu   sync.Mutex
	lastKeepAlive config.KeepAlive
	// peerWatch serializes registration/removal with closing the raw connection.
	// Once stopped, no watch may register a socket being closed.
	peerWatch struct {
		sync.Mutex
		stopped      bool
		registration *peeractive.Registration
	}
	// TLS allocates another buffered layer after the handshake. Keep the
	// normalized base connection buffer size here so the TLS layer can scale
	// from the caller's setting instead of falling back to unrelated constants.
	connBufferSize int
	rawConn        net.Conn
	readWriter     packetReadWriter
	limitReader    io.LimitedReader // reuse memory to reduce allocation
	logger         *zap.Logger
	remoteAddr     net.Addr
	// proxyNetworks limits which real peers may send a PROXY header.
	// Nil or empty accepts a header from any peer.
	proxyNetworks []*net.IPNet
	wrap          error
	header        [4]byte // reuse memory to reduce allocation
	inPackets     uint64
	outPackets    uint64
}

func NewPacketIO(conn net.Conn, lg *zap.Logger, bufferSize int, opts ...PacketIOption) *packetIO {
	bufferSize = normalizeConnBufferSize(bufferSize)
	p := &packetIO{
		connBufferSize: bufferSize,
		rawConn:        conn,
		logger:         lg,
		readWriter:     newBasicReadWriter(conn, bufferSize),
	}
	p.ApplyOpts(opts...)
	return p
}

func (p *packetIO) ApplyOpts(opts ...PacketIOption) {
	for _, opt := range opts {
		opt(p)
	}
}

func (p *packetIO) wrapErr(err error) error {
	return errors.Wrap(err, p.wrap)
}

func (p *packetIO) LocalAddr() net.Addr {
	return p.readWriter.LocalAddr()
}

func (p *packetIO) RemoteAddr() net.Addr {
	if p.remoteAddr != nil {
		return p.remoteAddr
	}
	return p.readWriter.RemoteAddr()
}

func (p *packetIO) ProxyAddr() net.Addr {
	return p.readWriter.ProxyAddr()
}

func (p *packetIO) ResetSequence() {
	p.readWriter.ResetSequence()
}

// GetSequence is used in tests to assert that the sequences on the client and server are equal.
func (p *packetIO) GetSequence() uint8 {
	return p.readWriter.Sequence()
}

// mysqlPayloadLen3 decodes the 24-bit little-endian payload length from the first 3 bytes of a MySQL packet header.
func mysqlPayloadLen3(hdr []byte) int {
	return int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
}

// consumeIncomingPhyHeader checks the wire sequence against the local reader, advances it, and returns payload length.
func (p *packetIO) consumeIncomingPhyHeader(hdr []byte) int {
	sequence, pktSequence := hdr[3], p.readWriter.Sequence()
	if sequence != pktSequence {
		p.logger.Warn("sequence mismatch", zap.Uint8("expected", pktSequence), zap.Uint8("actual", sequence))
	}
	p.readWriter.SetSequence(sequence + 1)
	return mysqlPayloadLen3(hdr)
}

// writeOutgoingPhyHeader writes a 4-byte MySQL physical header for payloadLen using dst's current sequence.
func writeOutgoingPhyHeader(dst packetReadWriter, hdr *[4]byte, payloadLen int) error {
	seq := dst.Sequence()
	hdr[0] = byte(payloadLen)
	hdr[1] = byte(payloadLen >> 8)
	hdr[2] = byte(payloadLen >> 16)
	hdr[3] = seq
	dst.SetSequence(seq + 1)
	_, err := dst.Write(hdr[:])
	return err
}

// readOnePacket reads one packet and returns the data without header, whether there are more packets and error if any.
// If limit >= 0, it returns an error if the packet size exceeds the limit.
// The caller may read a trailing zero-length packet when the previous packet length equals MaxPayloadLen.
func (p *packetIO) readOnePacket() ([]byte, bool, error) {
	if err := ReadFull(p.readWriter, p.header[:]); err != nil {
		return nil, false, errors.Wrap(err, ErrReadConn)
	}
	length := p.consumeIncomingPhyHeader(p.header[:])
	data := make([]byte, length)
	if err := ReadFull(p.readWriter, data); err != nil {
		return nil, false, errors.Wrap(err, ErrReadConn)
	}
	p.inPackets++
	return data, length == MaxPayloadLen, nil
}

// ReadPacket reads data and removes the header
func (p *packetIO) ReadPacket() (data []byte, err error) {
	p.readWriter.BeginRW(rwRead)
	for more := true; more; {
		var buf []byte
		buf, more, err = p.readOnePacket()
		if err != nil {
			err = p.wrapErr(err)
			return
		}
		if data == nil {
			data = buf
		} else {
			data = append(data, buf...)
		}
	}
	return data, nil
}

func (p *packetIO) PeekPacketFirstByte() (firstByte byte, firstPktLen int, err error) {
	p.readWriter.BeginRW(rwRead)
	// Peek the header first so we never ask bufio to read past the end of this
	// physical packet when n is larger than the payload (TCP is a byte stream).
	firstBytes, err := p.readWriter.Peek(5)
	if err != nil {
		return 0, 0, p.wrapErr(errors.Wrap(errors.WithStack(err), ErrReadConn))
	}
	firstPktLen = mysqlPayloadLen3(firstBytes)
	firstByte = firstBytes[4]
	return firstByte, firstPktLen, nil
}

func (p *packetIO) writeOnePacket(data []byte) (int, bool, error) {
	more := false
	length := len(data)
	if length >= MaxPayloadLen {
		// we need another packet, this is true even if
		// the current packet is of len(MaxPayloadLen) exactly
		length = MaxPayloadLen
		more = true
	}

	if err := writeOutgoingPhyHeader(p.readWriter, &p.header, length); err != nil {
		return 0, more, errors.Wrap(err, ErrWriteConn)
	}

	if _, err := p.readWriter.Write(data[:length]); err != nil {
		return 0, more, errors.Wrap(err, ErrWriteConn)
	}

	p.outPackets++
	return length, more, nil
}

// WritePacket writes data without a header
func (p *packetIO) WritePacket(data []byte, flush bool) (err error) {
	p.readWriter.BeginRW(rwWrite)
	for more := true; more; {
		var n int
		n, more, err = p.writeOnePacket(data)
		if err != nil {
			err = p.wrapErr(err)
			return
		}
		data = data[n:]
	}
	if flush {
		return p.Flush()
	}
	return nil
}

func (p *packetIO) ForwardPacketTo(destIO PacketIO, captureLimit int) ([]byte, error) {
	p.readWriter.BeginRW(rwRead)
	dest, _ := destIO.(*packetIO)
	if dest != nil {
		dest.readWriter.BeginRW(rwWrite)
	}
	var captureData []byte
	limit := captureLimit
	if limit > 0 {
		captureData = make([]byte, 0, limit)
	}
	for more := true; more; {
		var buf []byte
		var err error
		if buf, more, err = p.readOnePacket(); err != nil {
			err = p.wrapErr(err)
			return captureData, err
		}
		if limit > 0 {
			take := min(len(buf), limit)
			captureData = append(captureData, buf[:take]...)
			limit -= take
		}
		if dest != nil {
			if _, _, err := dest.writeOnePacket(buf); err != nil {
				return captureData, dest.wrapErr(errors.Wrap(err, ErrWriteConn))
			}
		}
	}
	if err := destIO.Flush(); err != nil {
		return nil, err
	}
	return captureData, nil
}

func (p *packetIO) ForwardUntil(destIO PacketIO, isEnd func(firstByte byte, firstPktLen int) (end, needData bool),
	process func(response []byte) error) error {
	p.readWriter.BeginRW(rwRead)
	dest, _ := destIO.(*packetIO)
	// destIO is not packetIO in traffic replay.
	if dest != nil {
		dest.readWriter.BeginRW(rwWrite)
	}
	p.limitReader.R = p.readWriter
	for {
		header, err := p.readWriter.Peek(5)
		if err != nil {
			return p.wrapErr(errors.Wrap(errors.WithStack(err), ErrReadConn))
		}
		length := mysqlPayloadLen3(header)
		end, needData := isEnd(header[4], length)
		var data []byte
		// Just call ReadFrom if the caller doesn't need the data, even if it's the last packet.
		if (end && needData) || dest == nil {
			// TODO: allocate a buffer from pool and return the buffer after `process`.
			data, err = p.ReadPacket()
			if err != nil {
				return p.wrapErr(errors.Wrap(err, ErrReadConn))
			}
			if err := destIO.WritePacket(data, false); err != nil {
				err = errors.Wrap(err, ErrWriteConn)
				if dest != nil {
					err = dest.wrapErr(err)
				}
				return err
			}
		} else {
			for {
				length = p.consumeIncomingPhyHeader(header)
				// Sequence may be different (e.g. with compression) so we can't just copy the data to the destination.
				dest.readWriter.SetSequence(dest.readWriter.Sequence() + 1)
				p.limitReader.N = int64(length + 4)
				if _, err := dest.readWriter.ReadFrom(&p.limitReader); err != nil {
					if errors.Is(err, bufio.ErrWriteFail) {
						return dest.wrapErr(errors.Wrap(err, ErrWriteConn))
					}
					return p.wrapErr(errors.Wrap(err, ErrReadConn))
				}
				p.inPackets++
				dest.outPackets++
				// For large packets, continue.
				if length < MaxPayloadLen {
					break
				}
				if header, err = p.readWriter.Peek(4); err != nil {
					return p.wrapErr(errors.Wrap(errors.WithStack(err), ErrReadConn))
				}
			}
		}

		if end {
			if process != nil {
				// data == nil iff needData == false
				return process(data)
			}
			return nil
		}
	}
}

func (p *packetIO) InBytes() uint64 {
	return p.readWriter.InBytes()
}

func (p *packetIO) OutBytes() uint64 {
	return p.readWriter.OutBytes()
}

func (p *packetIO) InPackets() uint64 {
	return p.inPackets
}

func (p *packetIO) OutPackets() uint64 {
	return p.outPackets
}

func (p *packetIO) Flush() error {
	if err := p.readWriter.Flush(); err != nil {
		return p.wrapErr(errors.Wrap(errors.WithStack(err), ErrFlushConn))
	}
	return nil
}

func (p *packetIO) SetKeepalive(cfg config.KeepAlive) error {
	p.keepAliveMu.Lock()
	defer p.keepAliveMu.Unlock()
	if cfg == p.lastKeepAlive {
		return nil
	}
	p.lastKeepAlive = cfg
	return keepalive.SetKeepalive(p.rawConn, cfg)
}

// LastKeepAlive is used for test.
func (p *packetIO) LastKeepAlive() config.KeepAlive {
	p.keepAliveMu.Lock()
	defer p.keepAliveMu.Unlock()
	return p.lastKeepAlive
}

func (p *packetIO) GracefulClose() error {
	// TLS/protocol handshakes may replace readWriter concurrently. Deadlines on
	// the immutable raw connection interrupt every wrapper without touching buffers.
	if err := p.rawConn.SetDeadline(time.Now()); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

func (p *packetIO) WatchPeerDisconnect(poller *peeractive.Poller, onClose func(peeractive.PeerClose)) {
	p.peerWatch.Lock()
	defer p.peerWatch.Unlock()
	if p.peerWatch.stopped || poller == nil {
		return
	}
	if err := p.peerWatch.registration.Unwatch(); err != nil {
		if p.logger != nil {
			p.logger.Warn("remove previous peer watch failed", zap.Error(err), zap.Stringer("peer", p.rawConn.RemoteAddr()))
		}
		return
	}
	registration, err := poller.Watch(p.rawConn, onClose)
	p.peerWatch.registration = registration
	if err != nil && p.logger != nil {
		p.logger.Warn("register peer watch failed", zap.Error(err), zap.Stringer("peer", p.rawConn.RemoteAddr()))
	}
}

func (p *packetIO) UnwatchPeerDisconnect() {
	p.peerWatch.Lock()
	defer p.peerWatch.Unlock()
	// A poller lock alone cannot prevent a watch from starting between Unwatch
	// and the raw Close. Keep registration disabled after releasing this lock.
	p.peerWatch.stopped = true
	if err := p.peerWatch.registration.Unwatch(); err != nil && !errors.Is(err, net.ErrClosed) && p.logger != nil {
		p.logger.Warn("remove peer watch failed", zap.Error(err), zap.Stringer("peer", p.rawConn.RemoteAddr()))
	}
}

// Abort closes the raw TCP connection without sending a TLS close_notify.
// TiDB treats unread alert bytes as a live peer, so an alert would not stop a running statement.
func (p *packetIO) Abort() error {
	// Delete the watch while RawConn.Control can still reference this socket.
	p.UnwatchPeerDisconnect()
	if err := p.rawConn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

func (p *packetIO) Close() error {
	// Delete the watch before closing; a cached numeric FD could be reused.
	p.UnwatchPeerDisconnect()
	var errs []error
	/*
		TODO: flush when we want to smoothly exit
		if err := p.Flush(); err != nil {
			errs = append(errs, err)
		}
	*/

	if err := p.readWriter.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		errs = append(errs, errors.WithStack(err))
	}
	return p.wrapErr(errors.Collect(ErrCloseConn, errs...))
}
