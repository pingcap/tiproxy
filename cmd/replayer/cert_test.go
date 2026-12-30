// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/logger"
	"github.com/pingcap/tiproxy/pkg/manager/cert"
	"github.com/stretchr/testify/require"
)

func TestApplyServerHTTPTLS(t *testing.T) {
	cfg := &config.Config{}
	require.NoError(t, applyServerHTTPTLS(cfg, "", "", ""))
	require.Empty(t, cfg.Security.ServerHTTPTLS.Cert)
	require.Empty(t, cfg.Security.ServerHTTPTLS.Key)
	require.Empty(t, cfg.Security.ServerHTTPTLS.CA)

	require.EqualError(t, applyServerHTTPTLS(cfg, "server.crt", "", ""), "HTTP TLS requires both --http-cert and --http-key")
	require.EqualError(t, applyServerHTTPTLS(cfg, "", "server.key", ""), "HTTP TLS requires both --http-cert and --http-key")
	require.EqualError(t, applyServerHTTPTLS(cfg, "", "", "ca.crt"), "HTTP TLS requires both --http-cert and --http-key")

	require.NoError(t, applyServerHTTPTLS(cfg, "server.crt", "server.key", "ca.crt"))
	require.Equal(t, "server.crt", cfg.Security.ServerHTTPTLS.Cert)
	require.Equal(t, "server.key", cfg.Security.ServerHTTPTLS.Key)
	require.Equal(t, "ca.crt", cfg.Security.ServerHTTPTLS.CA)
}

func TestCertManagerLoadsServerHTTPTLS(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile, caFile := writeTestCerts(t, dir)

	cfg := &config.Config{}
	require.NoError(t, applyServerHTTPTLS(cfg, certFile, keyFile, caFile))

	lg, _ := logger.CreateLoggerForTest(t)
	certMgr := cert.NewCertManager()
	require.NoError(t, certMgr.Init(cfg, lg, nil))
	t.Cleanup(certMgr.Close)

	tlsCfg := certMgr.ServerHTTPTLS()
	require.NotNil(t, tlsCfg)
	require.Equal(t, tls.RequireAnyClientCert, tlsCfg.ClientAuth)
}

func writeTestCerts(t *testing.T, dir string) (string, string, string) {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "replayer-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)

	certFile := filepath.Join(dir, "server.crt")
	keyFile := filepath.Join(dir, "server.key")
	caFile := filepath.Join(dir, "ca.crt")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	require.NoError(t, os.WriteFile(certFile, certPEM, 0o600))
	require.NoError(t, os.WriteFile(keyFile, keyPEM, 0o600))
	require.NoError(t, os.WriteFile(caFile, certPEM, 0o600))
	return certFile, keyFile, caFile
}
