// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package net

import (
	"bytes"
	"io"
	"net"
	"testing"

	"github.com/pingcap/tiproxy/pkg/proxy/proxyprotocol"
	"github.com/pingcap/tiproxy/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestProxyParse(t *testing.T) {
	tcpaddr, p := mockProxy(t)
	testPipeConn(t,
		func(t *testing.T, cli *packetIO) {
			b, err := p.ToBytes()
			require.NoError(t, err)
			_, err = io.Copy(cli.readWriter, bytes.NewReader(b))
			require.NoError(t, err)
			err = cli.WritePacket([]byte("hello"), true)
			require.NoError(t, err)
		},
		func(t *testing.T, srv *packetIO) {
			srv.ApplyOpts(WithProxy(nil))
			b, err := srv.ReadPacket()
			require.NoError(t, err)
			require.Equal(t, "hello", string(b))
			require.Equal(t, tcpaddr.String(), srv.RemoteAddr().String())
		},
		1,
	)
}

func TestProxyReadWrite(t *testing.T) {
	addr, p := mockProxy(t)
	message := []byte("hello world")
	testkit.TestTCPConn(t,
		func(t *testing.T, c net.Conn) {
			prw := newProxyClient(newBasicReadWriter(c, DefaultConnBufferSize), p)
			n, err := prw.Write(message)
			require.NoError(t, err)
			require.Equal(t, len(message), n)
			require.NoError(t, prw.Flush())
		},
		func(t *testing.T, c net.Conn) {
			prw := newProxyServer(newBasicReadWriter(c, DefaultConnBufferSize), nil, nil)
			proxyAddr := c.RemoteAddr().String()
			require.NotEqual(t, proxyAddr, addr.String())
			require.Equal(t, proxyAddr, prw.RemoteAddr().String())
			data := make([]byte, len(message))
			n, err := prw.Read(data)
			require.NoError(t, err)
			require.Equal(t, len(message), n)

			parsedAddr, ok := prw.Proxy().SrcAddress.(*net.TCPAddr)
			require.True(t, ok)
			require.Equal(t, addr.IP.To4(), parsedAddr.IP)
			require.Equal(t, addr.Port, parsedAddr.Port)
			require.Equal(t, addr.String(), prw.RemoteAddr().String())
			require.Equal(t, proxyAddr, prw.ProxyAddr().String())
		}, 1)
}

func TestProxyAllowlist(t *testing.T) {
	addr, p := mockProxy(t)
	message := []byte("hello world")
	_, untrusted, err := net.ParseCIDR("192.0.2.0/24")
	require.NoError(t, err)

	t.Run("trusted peer", func(t *testing.T) {
		testkit.TestTCPConn(t,
			func(t *testing.T, c net.Conn) {
				prw := newProxyClient(newBasicReadWriter(c, DefaultConnBufferSize), p)
				_, err := prw.Write(message)
				require.NoError(t, err)
				require.NoError(t, prw.Flush())
			},
			func(t *testing.T, c net.Conn) {
				// Use the accepted peer so the test does not assume IPv4 localhost.
				prw := newProxyServer(newBasicReadWriter(c, DefaultConnBufferSize), []*net.IPNet{peerIPNet(t, c.RemoteAddr())}, nil)
				data := make([]byte, len(message))
				// Peek may leave only the first chunk buffered. Read can return that chunk alone.
				n, err := io.ReadFull(prw, data)
				require.NoError(t, err)
				require.Equal(t, len(message), n)
				require.Equal(t, addr.String(), prw.RemoteAddr().String())
				require.NotNil(t, prw.Proxy())
				require.Equal(t, c.RemoteAddr().String(), prw.ProxyAddr().String())
			}, 1)
	})

	t.Run("untrusted header", func(t *testing.T) {
		// The header is flushed before the payload. Rejecting it must not close the
		// connection until the sender finishes, or the payload flush can fail.
		flushed := make(chan struct{})
		testkit.TestTCPConn(t,
			func(t *testing.T, c net.Conn) {
				defer close(flushed)
				prw := newProxyClient(newBasicReadWriter(c, DefaultConnBufferSize), p)
				_, err := prw.Write(message)
				require.NoError(t, err)
				require.NoError(t, prw.Flush())
			},
			func(t *testing.T, c net.Conn) {
				realPeer := c.RemoteAddr().String()
				prw := newProxyServer(newBasicReadWriter(c, DefaultConnBufferSize), []*net.IPNet{untrusted}, nil)
				data := make([]byte, len(message))
				_, err := prw.Read(data)
				require.ErrorIs(t, err, ErrUntrustedProxyProtocol)
				require.Equal(t, realPeer, prw.RemoteAddr().String())
				require.Nil(t, prw.Proxy())
				<-flushed
			}, 1)
	})

	t.Run("untrusted peer without header", func(t *testing.T) {
		testkit.TestTCPConn(t,
			func(t *testing.T, c net.Conn) {
				_, err := c.Write(message)
				require.NoError(t, err)
			},
			func(t *testing.T, c net.Conn) {
				realPeer := c.RemoteAddr().String()
				prw := newProxyServer(newBasicReadWriter(c, DefaultConnBufferSize), []*net.IPNet{untrusted}, nil)
				data := make([]byte, len(message))
				n, err := io.ReadFull(prw, data)
				require.NoError(t, err)
				require.Equal(t, len(message), n)
				require.Equal(t, message, data[:n])
				require.Equal(t, realPeer, prw.RemoteAddr().String())
				require.Nil(t, prw.Proxy())
			}, 1)
	})
}

func peerIPNet(t *testing.T, addr net.Addr) *net.IPNet {
	t.Helper()
	host, _, err := net.SplitHostPort(addr.String())
	require.NoError(t, err)
	ip := net.ParseIP(host)
	require.NotNil(t, ip)
	if v4 := ip.To4(); v4 != nil {
		return &net.IPNet{IP: v4, Mask: net.CIDRMask(32, 32)}
	}
	return &net.IPNet{IP: ip, Mask: net.CIDRMask(128, 128)}
}

func mockProxy(t *testing.T) (*net.TCPAddr, *proxyprotocol.Proxy) {
	tcpaddr, err := net.ResolveTCPAddr("tcp", "192.168.1.1:34")
	require.NoError(t, err)
	p := &proxyprotocol.Proxy{
		Version:    proxyprotocol.ProxyVersion2,
		Command:    proxyprotocol.ProxyCommandLocal,
		SrcAddress: tcpaddr,
		DstAddress: tcpaddr,
		TLV: []proxyprotocol.ProxyTlv{
			{
				Typ:     proxyprotocol.ProxyTlvALPN,
				Content: nil,
			},
			{
				Typ:     proxyprotocol.ProxyTlvUniqueID,
				Content: []byte("test"),
			},
		},
	}
	return tcpaddr, p
}
