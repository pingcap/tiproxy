// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package security

import (
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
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

func TestBuildClientTLSConfigRejectsMinTLSVersion(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	for _, ver := range []string{"TLSv", "tls", "v"} {
		_, err := BuildClientTLSConfig(lg, config.TLSConfig{MinTLSVersion: ver})
		require.ErrorIs(t, err, config.ErrInvalidConfigValue, ver)
	}
}

func TestRsaSize(t *testing.T) {
	sizes := []int{0, 512, 1024, 2048, 4096}
	var previousSerial []byte
	for _, size := range sizes {
		certPEM, _, _, err := createTempTLS(size, DefaultCertExpiration, "")
		require.NoError(t, err)
		cert := parseCertPEM(t, certPEM)
		bits := cert.PublicKey.(*rsa.PublicKey).N.BitLen()
		switch {
		case size <= 0:
			require.Equal(t, 4096, bits)
		case size < minRSAKeySize:
			require.Equal(t, minRSAKeySize, bits)
		default:
			require.Equal(t, size, bits)
		}
		require.NotEqual(t, 2019, cert.SerialNumber.Int64())
		require.NotEqual(t, []byte{1, 2, 3, 4, 6}, cert.SubjectKeyId)
		require.NotEqual(t, previousSerial, cert.SerialNumber.Bytes())
		previousSerial = cert.SerialNumber.Bytes()
	}
	_, _, _, err := createTempTLS(config.MaxRSAKeySize+1, DefaultCertExpiration, "")
	require.Error(t, err)
}

func parseCertPEM(t *testing.T, certPEM []byte) *x509.Certificate {
	t.Helper()
	block, _ := pem.Decode(certPEM)
	require.NotNil(t, block)
	cert, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err)
	return cert
}
