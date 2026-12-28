// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package backend

import (
	"crypto/tls"
	"net"
	"testing"

	"github.com/pingcap/tiproxy/lib/util/logger"
	"github.com/pingcap/tiproxy/lib/util/security"
	"github.com/pingcap/tiproxy/lib/util/waitgroup"
	pnet "github.com/pingcap/tiproxy/pkg/proxy/net"
	"github.com/stretchr/testify/require"
)

type tcpConnSuite struct {
	backendListener  net.Listener
	proxyListener    net.Listener
	backendTLSConfig *tls.Config
	clientTLSConfig  *tls.Config
	backendIO        pnet.PacketIO
	proxyBIO         pnet.PacketIO
	proxyCIO         pnet.PacketIO
	clientIO         pnet.PacketIO
	// clientConn and proxyClientConn are the sockets under clientIO and proxyCIO.
	clientConn      net.Conn
	proxyClientConn net.Conn
}

func newTCPConnSuite(t *testing.T) *tcpConnSuite {
	var err error

	r := &tcpConnSuite{}

	// Listen on IPv4 loopback so the dial address matches the test certificate SAN.
	r.backendListener, err = net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	r.proxyListener, err = net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	r.backendTLSConfig, r.clientTLSConfig, err = security.CreateTLSConfigForTest()
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, r.backendListener.Close())
		require.NoError(t, r.proxyListener.Close())
	})

	return r
}

func (tc *tcpConnSuite) newConn(t *testing.T, enableRoute bool) func() {
	lg, _ := logger.CreateLoggerForTest(t)
	var wg waitgroup.WaitGroup
	if !enableRoute {
		wg.Run(func() {
			conn, err := tc.backendListener.Accept()
			require.NoError(t, err)
			tc.backendIO = pnet.NewPacketIO(conn, lg, pnet.DefaultConnBufferSize)
		})
	}
	wg.Run(func() {
		if !enableRoute {
			backendConn, err := net.Dial("tcp", tc.backendListener.Addr().String())
			require.NoError(t, err)
			tc.proxyBIO = pnet.NewPacketIO(backendConn, lg, pnet.DefaultConnBufferSize, pnet.WithWrapError(ErrBackendConn))
		}
		clientConn, err := tc.proxyListener.Accept()
		require.NoError(t, err)
		tc.proxyClientConn = clientConn
		tc.proxyCIO = pnet.NewPacketIO(clientConn, lg, pnet.DefaultConnBufferSize, pnet.WithWrapError(ErrClientConn))
	})
	wg.Run(func() {
		conn, err := net.Dial("tcp", tc.proxyListener.Addr().String())
		require.NoError(t, err)
		tc.clientConn = conn
		tc.clientIO = pnet.NewPacketIO(conn, lg, pnet.DefaultConnBufferSize)
	})
	wg.Wait()
	return func() {
		//  may be closed twice
		_ = tc.clientIO.Close()
		_ = tc.proxyCIO.Close()
		if tc.proxyBIO != nil {
			_ = tc.proxyBIO.Close()
		}
		if tc.backendIO != nil {
			_ = tc.backendIO.Close()
		}
	}
}

func (tc *tcpConnSuite) reconnectBackend(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	var wg waitgroup.WaitGroup
	wg.Run(func() {
		_ = tc.backendIO.Close()
		conn, err := tc.backendListener.Accept()
		require.NoError(t, err)
		tc.backendIO = pnet.NewPacketIO(conn, lg, pnet.DefaultConnBufferSize)
	})
	wg.Run(func() {
		_ = tc.proxyBIO.Close()
		backendConn, err := net.Dial("tcp", tc.backendListener.Addr().String())
		require.NoError(t, err)
		tc.proxyBIO = pnet.NewPacketIO(backendConn, lg, pnet.DefaultConnBufferSize)
	})
	wg.Wait()
}

func (tc *tcpConnSuite) run(t *testing.T, clientRunner, backendRunner func(pnet.PacketIO) error, proxyRunner func(pnet.PacketIO, pnet.PacketIO) error) (cerr, berr, perr error) {
	var wg waitgroup.WaitGroup
	if clientRunner != nil {
		wg.Run(func() {
			cerr = clientRunner(tc.clientIO)
			if cerr != nil {
				_ = tc.clientIO.Close()
			}
			t.Logf("client quit, error: %v", cerr)
		})
	}
	if backendRunner != nil {
		wg.Run(func() {
			berr = backendRunner(tc.backendIO)
			if berr != nil {
				_ = tc.backendIO.Close()
			}
			t.Logf("backend quit, error: %v", berr)
		})
	}
	if proxyRunner != nil {
		wg.Run(func() {
			perr = proxyRunner(tc.proxyCIO, tc.proxyBIO)
			if perr != nil {
				_ = tc.proxyCIO.Close()
				if tc.proxyBIO != nil {
					_ = tc.proxyBIO.Close()
				}
			}
			t.Logf("proxy quit, error: %v", perr)
		})
	}
	wg.Wait()
	return
}
