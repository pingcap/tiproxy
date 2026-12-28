// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package security

import (
	"crypto/tls"
	"net"
	"testing"

	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/logger"
	"github.com/stretchr/testify/require"
)

func BenchmarkCreateTLS(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_, _, _, err := createTempTLS(0, DefaultCertExpiration, "")
		require.Nil(b, err)
	}
}

func TestParseMinTLSVersion(t *testing.T) {
	tests := []struct {
		verStr string
		verInt uint16
		err    bool
	}{
		{verStr: "1.0", err: true},
		{verStr: "v1.0", err: true},
		{verStr: "TLSv1.0", err: true},
		{verStr: "1.1", err: true},
		{verStr: "v1.1", err: true},
		{verStr: "TLSv1.1", err: true},
		{verStr: "1.2", verInt: tls.VersionTLS12},
		{verStr: "v1.2", verInt: tls.VersionTLS12},
		{verStr: "TLSv1.2", verInt: tls.VersionTLS12},
		{verStr: "1.3", verInt: tls.VersionTLS13},
		{verStr: "v1.3", verInt: tls.VersionTLS13},
		{verStr: "TLSv1.3", verInt: tls.VersionTLS13},
		{verStr: "unknown", err: true},
		{verStr: "1.4", err: true},
		{verStr: "TLSv", err: true},
		{verStr: "tls", err: true},
		{verStr: "v", err: true},
		{verInt: tls.VersionTLS12},
	}

	for _, test := range tests {
		res, err := config.ParseMinTLSVersion(test.verStr)
		if test.err {
			require.ErrorIs(t, err, config.ErrInvalidConfigValue, test.verStr)
			continue
		}
		require.NoError(t, err, test.verStr)
		require.Equal(t, test.verInt, res, test.verStr)
	}
}

func TestCreateTLSConfigForTestVerifiesServerCert(t *testing.T) {
	serverTLS, clientTLS, err := CreateTLSConfigForTest()
	require.NoError(t, err)
	require.False(t, clientTLS.InsecureSkipVerify)
	require.NotNil(t, clientTLS.RootCAs)
	require.Equal(t, "127.0.0.1", clientTLS.ServerName)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, ln.Close())
	})

	errCh := make(chan error, 1)
	go func() {
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			errCh <- acceptErr
			return
		}
		defer conn.Close()
		errCh <- tls.Server(conn, serverTLS).Handshake()
	}()

	conn, err := net.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	require.NoError(t, tls.Client(conn, clientTLS).Handshake())
	require.NoError(t, conn.Close())
	require.NoError(t, <-errCh)

	mismatched := clientTLS.Clone()
	mismatched.ServerName = "other.example"
	go func() {
		peer, acceptErr := ln.Accept()
		if acceptErr != nil {
			errCh <- acceptErr
			return
		}
		defer peer.Close()
		errCh <- tls.Server(peer, serverTLS).Handshake()
	}()
	conn, err = net.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	require.Error(t, tls.Client(conn, mismatched).Handshake())
	require.NoError(t, conn.Close())
	require.Error(t, <-errCh)
}

func TestBuildClientTLSConfigRejectsMinTLSVersion(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	for _, ver := range []string{"TLSv", "tls", "v"} {
		_, err := BuildClientTLSConfig(lg, config.TLSConfig{MinTLSVersion: ver})
		require.ErrorIs(t, err, config.ErrInvalidConfigValue, ver)
	}
}

func TestRsaSize(t *testing.T) {
	sizes := []int{0, 512, 1024, 2048, 4096}
	for _, size := range sizes {
		_, _, _, err := createTempTLS(size, DefaultCertExpiration, "")
		require.NoError(t, err)
	}
	_, _, _, err := createTempTLS(config.MaxRSAKeySize+1, DefaultCertExpiration, "")
	require.Error(t, err)
}
