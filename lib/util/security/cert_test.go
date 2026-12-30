// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package security

import (
	"bytes"
	"crypto/tls"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/logger"
	"github.com/pingcap/tiproxy/lib/util/waitgroup"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func TestCertServer(t *testing.T) {
	logger, _ := logger.CreateLoggerForTest(t)
	tmpdir := t.TempDir()
	certPath := filepath.Join(tmpdir, "cert")
	keyPath := filepath.Join(tmpdir, "key")
	caPath := filepath.Join(tmpdir, "ca")

	require.NoError(t, CreateTLSCertificates(logger, certPath, keyPath, caPath, 1024, time.Hour, ""))

	type certCase struct {
		config.TLSConfig
		server  bool
		checker func(*testing.T, *tls.Config, *CertInfo)
	}

	cases := []certCase{
		{
			server: true,
			checker: func(t *testing.T, c *tls.Config, ci *CertInfo) {
				require.Nil(t, c)
				require.Nil(t, ci.cert.Load())
			},
		},
		{
			server: true,
			TLSConfig: config.TLSConfig{
				CA:         caPath,
				RSAKeySize: 1024,
			},
			checker: func(t *testing.T, c *tls.Config, ci *CertInfo) {
				require.Nil(t, c)
				require.Nil(t, ci.cert.Load())
			},
		},
		{
			server: true,
			TLSConfig: config.TLSConfig{
				AutoCerts:  true,
				RSAKeySize: 1024,
			},
			checker: func(t *testing.T, c *tls.Config, ci *CertInfo) {
				require.NotNil(t, c)
				require.Nil(t, c.ClientCAs)
				require.NotNil(t, ci.cert.Load())
				require.Equal(t, tls.VersionTLS12, int(c.MinVersion))
			},
		},
		{
			server: true,
			TLSConfig: config.TLSConfig{
				Cert:       certPath,
				Key:        keyPath,
				RSAKeySize: 1024,
			},
			checker: func(t *testing.T, c *tls.Config, ci *CertInfo) {
				require.NotNil(t, c)
				require.Nil(t, c.ClientCAs)
				require.NotNil(t, ci.cert.Load())
				require.Equal(t, tls.VersionTLS12, int(c.MinVersion))
			},
		},
		{
			server: true,
			TLSConfig: config.TLSConfig{
				Cert:       certPath,
				Key:        keyPath,
				CA:         caPath,
				RSAKeySize: 1024,
			},
			checker: func(t *testing.T, c *tls.Config, ci *CertInfo) {
				require.NotNil(t, c)
				require.Equal(t, tls.RequireAnyClientCert, c.ClientAuth)
				require.NotNil(t, c.ClientCAs)
				require.NotNil(t, ci.cert.Load())
				require.Equal(t, tls.VersionTLS12, int(c.MinVersion))
			},
		},
		{
			server: true,
			TLSConfig: config.TLSConfig{
				Cert:          certPath,
				Key:           keyPath,
				CA:            caPath,
				MinTLSVersion: "1.3",
				RSAKeySize:    1024,
			},
			checker: func(t *testing.T, c *tls.Config, ci *CertInfo) {
				require.NotNil(t, c)
				require.Equal(t, tls.RequireAnyClientCert, c.ClientAuth)
				require.NotNil(t, c.ClientCAs)
				require.NotNil(t, ci.cert.Load())
				require.Equal(t, tls.VersionTLS13, int(c.MinVersion))
			},
		},
		{
			server: true,
			TLSConfig: config.TLSConfig{
				Cert:       certPath,
				Key:        keyPath,
				CA:         caPath,
				SkipCA:     true,
				RSAKeySize: 1024,
			},
			checker: func(t *testing.T, c *tls.Config, ci *CertInfo) {
				require.NotNil(t, c)
				require.Equal(t, tls.RequestClientCert, c.ClientAuth)
				require.NotNil(t, c.ClientCAs)
				require.NotNil(t, ci.cert.Load())
				require.Equal(t, tls.VersionTLS12, int(c.MinVersion))
			},
		},
		{
			server: true,
			TLSConfig: config.TLSConfig{
				AutoCerts:  true,
				CA:         caPath,
				RSAKeySize: 1024,
			},
			checker: func(t *testing.T, c *tls.Config, ci *CertInfo) {
				require.NotNil(t, c)
				require.Equal(t, tls.RequireAnyClientCert, c.ClientAuth)
				require.NotNil(t, c.ClientCAs)
				require.NotNil(t, ci.cert.Load())
				require.Equal(t, tls.VersionTLS12, int(c.MinVersion))
			},
		},
		{
			server: true,
			TLSConfig: config.TLSConfig{
				AutoCerts:     true,
				CA:            caPath,
				MinTLSVersion: "v1.3",
				RSAKeySize:    1024,
			},
			checker: func(t *testing.T, c *tls.Config, ci *CertInfo) {
				require.NotNil(t, c)
				require.Equal(t, tls.RequireAnyClientCert, c.ClientAuth)
				require.NotNil(t, c.ClientCAs)
				require.NotNil(t, ci.cert.Load())
				require.Equal(t, tls.VersionTLS13, int(c.MinVersion))
			},
		},
		{
			checker: func(t *testing.T, c *tls.Config, ci *CertInfo) {
				require.Nil(t, c)
				require.Nil(t, ci.cert.Load())
			},
		},
		{
			TLSConfig: config.TLSConfig{
				Cert:       certPath,
				Key:        keyPath,
				RSAKeySize: 1024,
			},
			checker: func(t *testing.T, c *tls.Config, ci *CertInfo) {
				require.Nil(t, c)
				require.Nil(t, ci.cert.Load())
			},
		},
		{
			TLSConfig: config.TLSConfig{
				SkipCA:     true,
				RSAKeySize: 1024,
			},
			checker: func(t *testing.T, c *tls.Config, ci *CertInfo) {
				require.NotNil(t, c)
				require.Nil(t, c.RootCAs)
				require.Nil(t, ci.cert.Load())
				require.Equal(t, tls.VersionTLS12, int(c.MinVersion))
			},
		},
		{
			TLSConfig: config.TLSConfig{
				SkipCA:     true,
				Cert:       certPath,
				RSAKeySize: 1024,
			},
			checker: func(t *testing.T, c *tls.Config, ci *CertInfo) {
				require.NotNil(t, c)
				require.Nil(t, c.RootCAs)
				require.Nil(t, ci.cert.Load())
				require.Equal(t, tls.VersionTLS12, int(c.MinVersion))
			},
		},
		{
			TLSConfig: config.TLSConfig{
				CA:         caPath,
				RSAKeySize: 1024,
			},
			checker: func(t *testing.T, c *tls.Config, ci *CertInfo) {
				require.NotNil(t, c)
				require.NotNil(t, c.RootCAs)
				require.Nil(t, ci.cert.Load())
				require.Equal(t, tls.VersionTLS12, int(c.MinVersion))
			},
		},
		{
			TLSConfig: config.TLSConfig{
				Cert:       certPath,
				Key:        keyPath,
				CA:         caPath,
				RSAKeySize: 1024,
			},
			checker: func(t *testing.T, c *tls.Config, ci *CertInfo) {
				require.NotNil(t, c)
				require.NotNil(t, c.RootCAs)
				require.NotNil(t, ci.cert.Load())
				require.Equal(t, tls.VersionTLS12, int(c.MinVersion))
			},
		},
		{
			TLSConfig: config.TLSConfig{
				Cert:          certPath,
				Key:           keyPath,
				CA:            caPath,
				MinTLSVersion: "TLSv1.3",
				RSAKeySize:    1024,
			},
			checker: func(t *testing.T, c *tls.Config, ci *CertInfo) {
				require.NotNil(t, c)
				require.NotNil(t, c.RootCAs)
				require.NotNil(t, ci.cert.Load())
				require.Equal(t, tls.VersionTLS13, int(c.MinVersion))
			},
		},
	}

	for i, tc := range cases {
		ci := NewCert(tc.server)
		ci.SetConfig(tc.TLSConfig)
		tcfg, err := ci.Reload(logger)
		require.NoError(t, err, "case %d", i)
		if tc.checker != nil {
			tc.checker(t, tcfg, ci)
		}
	}
}

func TestRejectMinTLSVersion(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	for _, ver := range []string{"1.0", "1.1", "v1.0", "TLSv1.1", "unknown", "TLSv", "tls", "v"} {
		for _, server := range []bool{true, false} {
			ci := NewCert(server)
			ci.SetConfig(config.TLSConfig{MinTLSVersion: ver})
			_, err := ci.Reload(lg)
			require.ErrorIs(t, err, config.ErrInvalidConfigValue, "%s server=%v", ver, server)
		}
	}
}

func TestReload(t *testing.T) {
	lg, text := logger.CreateLoggerForTest(t)
	tmpdir := t.TempDir()
	certPath := filepath.Join(tmpdir, "cert")
	keyPath := filepath.Join(tmpdir, "key")
	caPath := filepath.Join(tmpdir, "ca")
	cfg := config.TLSConfig{
		CA:   caPath,
		Cert: certPath,
		Key:  keyPath,
	}

	// Create a cert and record the expiration.
	require.NoError(t, CreateTLSCertificates(lg, certPath, keyPath, caPath, 1024, time.Hour, ""))
	ci := NewCert(true)
	ci.SetConfig(cfg)
	tcfg, err := ci.Reload(lg)
	require.NoError(t, err)
	require.NotNil(t, tcfg)
	expire1 := ci.getExpireTime()
	require.Equal(t, 1, strings.Count(text.String(), "update cert expiration"))
	require.Equal(t, 1, strings.Count(text.String(), "cert will expire"))

	// Replace the cert and then reload. Check that the expiration is different.
	err = CreateTLSCertificates(lg, certPath, keyPath, caPath, 1024, 25*time.Hour, "")
	require.NoError(t, err)
	_, err = ci.Reload(lg)
	require.NoError(t, err)
	expire2 := ci.getExpireTime()
	require.NotEqual(t, expire1, expire2)
	require.Equal(t, 2, strings.Count(text.String(), "update cert expiration"))
	require.Equal(t, 1, strings.Count(text.String(), "cert will expire"))
}

func TestAutoCerts(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	cfg := config.TLSConfig{
		AutoCerts:  true,
		RSAKeySize: 1024,
	}

	// Create an auto cert.
	ci := NewCert(true)
	ci.SetConfig(cfg)
	tcfg, err := ci.Reload(lg)
	require.NoError(t, err)
	require.NotNil(t, tcfg)
	cert1 := ci.cert.Load()
	expire1 := ci.getExpireTime()
	require.WithinDuration(t, expire1.Add(-recreateAutoCertAdvance), time.Unix(ci.autoCertExp.Load(), 0), time.Second)
	require.True(t, ci.autoCertExp.Load() < expire1.Unix())

	// The cert will not be recreated now.
	ci.cfg.Load().AutoExpireDuration = (DefaultCertExpiration - time.Hour).String()
	require.NoError(t, err)
	_, err = ci.Reload(lg)
	cert2 := ci.cert.Load()
	require.Equal(t, cert1, cert2)
	expire2 := ci.getExpireTime()
	require.Equal(t, expire1, expire2)

	// The cert will be recreated when it almost expires.
	ci.autoCertExp.Store(time.Now().Add(-time.Minute).Unix())
	require.NoError(t, err)
	_, err = ci.Reload(lg)
	require.NoError(t, err)
	expire3 := ci.getExpireTime()
	require.NotEqual(t, expire1, expire3)
	require.WithinDuration(t, expire3.Add(-recreateAutoCertAdvance), time.Unix(ci.autoCertExp.Load(), 0), time.Second)
}

func TestAutoCertExpireDuration(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	tests := []struct {
		name     string
		raw      string
		lifetime time.Duration
		lead     time.Duration
	}{
		{name: "configured", raw: (72 * time.Hour).String(), lifetime: 72 * time.Hour, lead: recreateAutoCertAdvance},
		{name: "unset", raw: "", lifetime: DefaultCertExpiration, lead: recreateAutoCertAdvance},
		{name: "short", raw: time.Hour.String(), lifetime: time.Hour, lead: 30 * time.Minute},
		{name: "just over 24h", raw: (24*time.Hour + time.Second).String(), lifetime: 24*time.Hour + time.Second, lead: (24*time.Hour + time.Second) / 2},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ci := NewCert(true)
			ci.SetConfig(config.TLSConfig{
				AutoCerts:          true,
				RSAKeySize:         1024,
				AutoExpireDuration: tc.raw,
			})
			before := time.Now()
			_, err := ci.Reload(lg)
			require.NoError(t, err)
			after := time.Now()

			expire := ci.getExpireTime()
			require.WithinDuration(t, before.Add(tc.lifetime), expire, after.Sub(before)+time.Second)
			renewAt := time.Unix(ci.autoCertExp.Load(), 0)
			require.WithinDuration(t, expire.Add(-tc.lead), renewAt, time.Second)
			require.True(t, renewAt.Before(expire))
			require.True(t, renewAt.After(before))

			cert := ci.cert.Load()
			_, err = ci.Reload(lg)
			require.NoError(t, err)
			require.Equal(t, cert, ci.cert.Load())
		})
	}
}

func TestAutoCertRecreateWhenExpired(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	ci := NewCert(true)
	ci.SetConfig(config.TLSConfig{
		AutoCerts:          true,
		RSAKeySize:         1024,
		AutoExpireDuration: (2 * time.Second).String(),
	})
	_, err := ci.Reload(lg)
	require.NoError(t, err)
	expired := ci.cert.Load()
	if d := time.Until(ci.getExpireTime()); d > 0 {
		time.Sleep(d + 20*time.Millisecond)
	}
	require.False(t, ci.getExpireTime().After(time.Now()))

	// A stale deadline must not keep the expired certificate in use.
	ci.autoCertExp.Store(time.Now().Add(DefaultCertExpiration).Unix())
	_, err = ci.Reload(lg)
	require.NoError(t, err)
	require.NotEqual(t, expired, ci.cert.Load())
	expire := ci.getExpireTime()
	require.True(t, expire.After(time.Now()))
	require.WithinDuration(t, expire.Add(-time.Second), time.Unix(ci.autoCertExp.Load(), 0), time.Second)
}

func TestAutoCertBadExpireDuration(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	ci := NewCert(true)
	ci.SetConfig(config.TLSConfig{
		AutoCerts:          true,
		RSAKeySize:         1024,
		AutoExpireDuration: time.Hour.String(),
	})
	_, err := ci.Reload(lg)
	require.NoError(t, err)
	cert := ci.cert.Load()
	ci.autoCertExp.Store(time.Now().Add(-time.Minute).Unix())
	deadline := ci.autoCertExp.Load()

	for _, raw := range []string{"30d", "0s", "-1h"} {
		ci.cfg.Load().AutoExpireDuration = raw
		_, err = ci.Reload(lg)
		require.ErrorIs(t, err, config.ErrInvalidConfigValue)
		require.Equal(t, cert, ci.cert.Load())
		require.Equal(t, deadline, ci.autoCertExp.Load())
	}
}

func TestSetConfig(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	ci := NewCert(false)
	cfg := config.TLSConfig{
		SkipCA: true,
	}
	ci.SetConfig(cfg)
	tcfg, err := ci.Reload(lg)
	require.NoError(t, err)
	require.NotNil(t, tcfg)
	require.True(t, tcfg.InsecureSkipVerify)

	cfg = config.TLSConfig{
		SkipCA: false,
	}
	ci.SetConfig(cfg)
	tcfg, err = ci.Reload(lg)
	require.NoError(t, err)
	require.Nil(t, tcfg)
}

// Test that a cert pool can store multiple CAs and every CA works.
func TestCertPool(t *testing.T) {
	tmpdir := t.TempDir()
	lg, _ := logger.CreateLoggerForTest(t)
	caPath1 := filepath.Join(tmpdir, "c1", "ca")
	keyPath1 := filepath.Join(tmpdir, "c1", "key")
	certPath1 := filepath.Join(tmpdir, "c1", "cert")
	caPath2 := filepath.Join(tmpdir, "c2", "ca")
	keyPath2 := filepath.Join(tmpdir, "c2", "key")
	certPath2 := filepath.Join(tmpdir, "c2", "cert")

	require.NoError(t, CreateTLSCertificates(lg, certPath1, keyPath1, caPath1, 1024, DefaultCertExpiration, ""))
	require.NoError(t, CreateTLSCertificates(lg, certPath2, keyPath2, caPath2, 1024, DefaultCertExpiration, ""))

	serverCfg := config.TLSConfig{
		Cert: certPath1,
		Key:  keyPath1,
	}
	serverCert := NewCert(true)
	serverCert.cfg.Store(&serverCfg)
	serverTLS, err := serverCert.Reload(lg)
	require.NoError(t, err)

	clientCfg := config.TLSConfig{
		CA: caPath2,
	}
	clientCert := NewCert(false)
	clientCert.cfg.Store(&clientCfg)
	clientTLS, err := clientCert.Reload(lg)
	require.NoError(t, err)
	// caPath2 fails to verify certPath1.
	clientErr, serverErr := connectWithTLS(clientTLS, serverTLS)
	require.Error(t, clientErr)
	require.Error(t, serverErr)

	// Add both caPath1 and caPath2 to the cert pool and it succeeds to verify certPath1.
	caPEM, err := os.ReadFile(caPath1)
	require.NoError(t, err)
	require.True(t, clientTLS.RootCAs.AppendCertsFromPEM(caPEM))
	clientErr, serverErr = connectWithTLS(clientTLS, serverTLS)
	require.NoError(t, clientErr)
	require.NoError(t, serverErr)

	// The cert pool can also verify certPath2.
	serverCfg = config.TLSConfig{
		Cert: certPath2,
		Key:  keyPath2,
	}
	serverCert.cfg.Store(&serverCfg)
	serverTLS, err = serverCert.Reload(lg)
	require.NoError(t, err)
	clientErr, serverErr = connectWithTLS(clientTLS, serverTLS)
	require.NoError(t, clientErr)
	require.NoError(t, serverErr)
}

func connectWithTLS(ctls, stls *tls.Config) (clientErr, serverErr error) {
	client, server := net.Pipe()
	if ctls != nil && ctls.ServerName == "" {
		cloned := ctls.Clone()
		// Generated test certificates include 127.0.0.1 and no DNS SAN.
		cloned.ServerName = "127.0.0.1"
		ctls = cloned
	}
	var wg waitgroup.WaitGroup
	wg.Run(func() {
		tlsConn := tls.Client(client, ctls)
		clientErr = tlsConn.Handshake()
		_ = client.Close()
	})
	wg.Run(func() {
		tlsConn := tls.Server(server, stls)
		serverErr = tlsConn.Handshake()
		_ = server.Close()
	})
	wg.Wait()
	return
}

func TestCommonName(t *testing.T) {
	tests := []struct {
		commonName string
		allowedCN  []string
		success    bool
	}{
		{
			commonName: "",
			allowedCN:  []string{"server1"},
			success:    false,
		},
		{
			commonName: "server1",
			allowedCN:  []string{"server1"},
			success:    true,
		},
		{
			commonName: "server1",
			allowedCN:  []string{"server2"},
			success:    false,
		},
		{
			commonName: "server1",
			allowedCN:  []string{"server2", "server1"},
			success:    true,
		},
	}

	tmpdir := t.TempDir()
	lg, _ := logger.CreateLoggerForTest(t)
	clientCertPath := filepath.Join(tmpdir, "c1", "cert")
	clientKeyPath := filepath.Join(tmpdir, "c1", "key")
	clientCAPath := filepath.Join(tmpdir, "c1", "ca")
	serverCertPath := filepath.Join(tmpdir, "c2", "cert")
	serverKeyPath := filepath.Join(tmpdir, "c2", "key")
	serverCAPath := filepath.Join(tmpdir, "c2", "ca")
	require.NoError(t, CreateTLSCertificates(lg, serverCertPath, serverKeyPath, serverCAPath, 2048, DefaultCertExpiration, ""))

	for i, test := range tests {
		require.NoError(t, CreateTLSCertificates(lg, clientCertPath, clientKeyPath, clientCAPath, 2048, DefaultCertExpiration, test.commonName))
		serverCfg := config.TLSConfig{
			CertAllowedCN: test.allowedCN,
			Cert:          serverCertPath,
			Key:           serverKeyPath,
			CA:            clientCAPath,
		}
		serverCert := NewCert(true)
		serverCert.cfg.Store(&serverCfg)
		serverTLS, err := serverCert.Reload(lg)
		require.NoError(t, err)

		clientCfg := config.TLSConfig{
			Cert: clientCertPath,
			Key:  clientKeyPath,
			CA:   serverCAPath,
		}
		clientCert := NewCert(false)
		clientCert.cfg.Store(&clientCfg)
		clientTLS, err := clientCert.Reload(lg)
		require.NoError(t, err)

		clientErr, serverErr := connectWithTLS(clientTLS, serverTLS)
		if test.success {
			require.NoError(t, clientErr, "case %d", i)
			require.NoError(t, serverErr, "case %d", i)
		} else {
			require.Error(t, serverErr, "case %d", i)
		}
	}
}

func TestClientVerifiesServerNameAndCN(t *testing.T) {
	tmpdir := t.TempDir()
	lg, _ := logger.CreateLoggerForTest(t)
	certPath := filepath.Join(tmpdir, "cert")
	keyPath := filepath.Join(tmpdir, "key")
	caPath := filepath.Join(tmpdir, "ca")
	require.NoError(t, CreateTLSCertificates(lg, certPath, keyPath, caPath, 2048, DefaultCertExpiration, "tidb"))

	serverCert := NewCert(true)
	serverCert.SetConfig(config.TLSConfig{Cert: certPath, Key: keyPath})
	serverTLS, err := serverCert.Reload(lg)
	require.NoError(t, err)

	clientCert := NewCert(false)
	clientCert.SetConfig(config.TLSConfig{CA: caPath, CertAllowedCN: []string{"tidb"}})
	clientTLS, err := clientCert.Reload(lg)
	require.NoError(t, err)

	clientErr, serverErr := connectWithTLS(clientTLS, serverTLS)
	require.NoError(t, clientErr)
	require.NoError(t, serverErr)

	mismatched := clientTLS.Clone()
	mismatched.ServerName = "other.example"
	clientErr, _ = connectWithTLS(mismatched, serverTLS)
	require.Error(t, clientErr)

	// A failed reload must keep the previous CA and CN policy together.
	clientCert.SetConfig(config.TLSConfig{CA: filepath.Join(tmpdir, "missing"), CertAllowedCN: []string{"pd"}})
	_, err = clientCert.Reload(lg)
	require.Error(t, err)
	clientErr, serverErr = connectWithTLS(clientTLS, serverTLS)
	require.NoError(t, clientErr)
	require.NoError(t, serverErr)

	clientCert.SetConfig(config.TLSConfig{CA: caPath, CertAllowedCN: []string{"pd"}})
	clientTLS, err = clientCert.Reload(lg)
	require.NoError(t, err)
	clientErr, _ = connectWithTLS(clientTLS, serverTLS)
	require.Error(t, clientErr)

	require.Nil(t, clientTLS.VerifyPeerCertificate)
	require.NotNil(t, clientTLS.VerifyConnection)
	require.Error(t, clientTLS.VerifyConnection(tls.ConnectionState{}))
}

func TestServerCertAllowedCNRequiresCA(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert")
	keyPath := filepath.Join(dir, "key")
	caPath := filepath.Join(dir, "ca")
	require.NoError(t, CreateTLSCertificates(lg, certPath, keyPath, caPath, 2048, DefaultCertExpiration, ""))

	serverCert := NewCert(true)
	serverCert.SetConfig(config.TLSConfig{
		Cert:          certPath,
		Key:           keyPath,
		CertAllowedCN: []string{"tidb"},
	})
	serverTLS, err := serverCert.Reload(lg)
	require.EqualError(t, err, "cert-allowed-cn requires ca to verify client certificates")
	require.Nil(t, serverTLS)
}

func TestServerAllowedCNWithoutCertRequiresCA(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	serverCert := NewCert(true)
	serverCert.SetConfig(config.TLSConfig{
		CertAllowedCN: []string{"tidb"},
	})
	serverTLS, err := serverCert.Reload(lg)
	require.EqualError(t, err, "cert-allowed-cn requires ca to verify client certificates")
	require.Nil(t, serverTLS)

	serverCert.SetConfig(config.TLSConfig{})
	serverTLS, err = serverCert.Reload(lg)
	require.NoError(t, err)
	require.Nil(t, serverTLS)
}

func TestServerRejectedAllowedCNReloadKeepsCertificate(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	dir := t.TempDir()
	certPathA := filepath.Join(dir, "a", "cert")
	keyPathA := filepath.Join(dir, "a", "key")
	caPathA := filepath.Join(dir, "a", "ca")
	certPathB := filepath.Join(dir, "b", "cert")
	keyPathB := filepath.Join(dir, "b", "key")
	caPathB := filepath.Join(dir, "b", "ca")
	require.NoError(t, CreateTLSCertificates(lg, certPathA, keyPathA, caPathA, 2048, DefaultCertExpiration, "server-a"))
	require.NoError(t, CreateTLSCertificates(lg, certPathB, keyPathB, caPathB, 2048, DefaultCertExpiration, "server-b"))

	serverCert := NewCert(true)
	serverCert.SetConfig(config.TLSConfig{
		Cert: certPathA,
		Key:  keyPathA,
	})
	serverTLS, err := serverCert.Reload(lg)
	require.NoError(t, err)
	certA, err := serverTLS.GetCertificate(nil)
	require.NoError(t, err)
	require.NotEmpty(t, certA.Certificate)

	serverCert.SetConfig(config.TLSConfig{
		Cert:          certPathB,
		Key:           keyPathB,
		CertAllowedCN: []string{"tidb"},
	})
	rejected, err := serverCert.Reload(lg)
	require.EqualError(t, err, "cert-allowed-cn requires ca to verify client certificates")
	require.Nil(t, rejected)

	kept, err := serverTLS.GetCertificate(nil)
	require.NoError(t, err)
	require.Equal(t, certA.Certificate, kept.Certificate)
}

func TestServerCAAndAllowedCN(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert")
	keyPath := filepath.Join(dir, "key")
	caPath := filepath.Join(dir, "ca")
	require.NoError(t, CreateTLSCertificates(lg, certPath, keyPath, caPath, 2048, DefaultCertExpiration, "tidb"))

	serverCert := NewCert(true)
	serverCert.SetConfig(config.TLSConfig{
		Cert:          certPath,
		Key:           keyPath,
		CA:            caPath,
		CertAllowedCN: []string{"tidb"},
	})
	serverTLS, err := serverCert.Reload(lg)
	require.NoError(t, err)
	require.NotEqual(t, tls.NoClientCert, serverTLS.ClientAuth)
	require.NotNil(t, serverTLS.ClientCAs)
	require.NotNil(t, serverTLS.VerifyConnection)
}

func TestServerNoCALogsWithoutClientAuth(t *testing.T) {
	setupLg, _ := logger.CreateLoggerForTest(t)
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert")
	keyPath := filepath.Join(dir, "key")
	caPath := filepath.Join(dir, "ca")
	require.NoError(t, CreateTLSCertificates(setupLg, certPath, keyPath, caPath, 2048, DefaultCertExpiration, ""))

	var buf bytes.Buffer
	lg := zap.New(zapcore.NewCore(
		zapcore.NewConsoleEncoder(zap.NewDevelopmentEncoderConfig()),
		zapcore.AddSync(&buf),
		zap.InfoLevel,
	))

	serverCert := NewCert(true)
	serverCert.SetConfig(config.TLSConfig{
		Cert: certPath,
		Key:  keyPath,
	})
	serverTLS, err := serverCert.Reload(lg)
	require.NoError(t, err)
	require.NotNil(t, serverTLS)
	require.Equal(t, tls.NoClientCert, serverTLS.ClientAuth)
	require.Nil(t, serverTLS.ClientCAs)
	require.Nil(t, serverTLS.VerifyConnection)
	require.Contains(t, buf.String(), "no CA configured, server will not authenticate clients and cert-allowed-cn is not enforced")
	require.Contains(t, buf.String(), "INFO")
}

func TestClientReloadRemovesCertificate(t *testing.T) {
	lg, _ := logger.CreateLoggerForTest(t)
	dir := t.TempDir()
	cfg := config.TLSConfig{
		CA:   filepath.Join(dir, "ca"),
		Cert: filepath.Join(dir, "cert"),
		Key:  filepath.Join(dir, "key"),
	}
	require.NoError(t, CreateTLSCertificates(lg, cfg.Cert, cfg.Key, cfg.CA, 2048, DefaultCertExpiration, ""))
	client := NewCert(false)
	client.SetConfig(cfg)
	oldTLS, err := client.Reload(lg)
	require.NoError(t, err)

	client.SetConfig(config.TLSConfig{CA: filepath.Join(dir, "missing")})
	_, err = client.Reload(lg)
	require.Error(t, err)
	cert, err := oldTLS.GetClientCertificate(nil)
	require.NoError(t, err)
	require.NotEmpty(t, cert.Certificate)

	client.SetConfig(config.TLSConfig{CA: cfg.CA})
	newTLS, err := client.Reload(lg)
	require.NoError(t, err)
	cert, err = newTLS.GetClientCertificate(nil)
	require.NoError(t, err)
	require.NotNil(t, cert)
	require.Empty(t, cert.Certificate)
}

func TestClientChecksCNOnResumedSession(t *testing.T) {
	tmpdir := t.TempDir()
	lg, _ := logger.CreateLoggerForTest(t)
	certPath := filepath.Join(tmpdir, "cert")
	keyPath := filepath.Join(tmpdir, "key")
	caPath := filepath.Join(tmpdir, "ca")
	require.NoError(t, CreateTLSCertificates(lg, certPath, keyPath, caPath, 2048, DefaultCertExpiration, "tidb"))

	serverCert := NewCert(true)
	serverCert.SetConfig(config.TLSConfig{Cert: certPath, Key: keyPath})
	serverTLS, err := serverCert.Reload(lg)
	require.NoError(t, err)

	clientCert := NewCert(false)
	clientCert.SetConfig(config.TLSConfig{CA: caPath, CertAllowedCN: []string{"tidb"}})
	clientTLS, err := clientCert.Reload(lg)
	require.NoError(t, err)
	clientTLS = clientTLS.Clone()
	clientTLS.ServerName = "127.0.0.1"
	clientTLS.ClientSessionCache = tls.NewLRUClientSessionCache(4)

	_, first := handshakeWithTLS(t, clientTLS, serverTLS)
	require.False(t, first.DidResume)

	checkedOnResume := false
	resumeTLS := clientTLS.Clone()
	origVerify := resumeTLS.VerifyConnection
	resumeTLS.VerifyConnection = func(cs tls.ConnectionState) error {
		if cs.DidResume {
			checkedOnResume = true
		}
		return origVerify(cs)
	}
	_, resumed := handshakeWithTLS(t, resumeTLS, serverTLS)
	require.True(t, resumed.DidResume)
	require.True(t, checkedOnResume)

	clientCert.SetConfig(config.TLSConfig{CA: caPath, CertAllowedCN: []string{"pd"}})
	rejectedTLS, err := clientCert.Reload(lg)
	require.NoError(t, err)
	rejected := rejectedTLS.Clone()
	rejected.ServerName = "127.0.0.1"
	rejected.ClientSessionCache = clientTLS.ClientSessionCache
	clientErr, _ := connectWithTLS(rejected, serverTLS)
	require.Error(t, clientErr)
}

func handshakeWithTLS(t *testing.T, ctls, stls *tls.Config) (tls.ConnectionState, tls.ConnectionState) {
	t.Helper()
	client, server := net.Pipe()
	serverErr := make(chan error, 1)
	var serverState tls.ConnectionState
	go func() {
		tlsConn := tls.Server(server, stls)
		err := tlsConn.Handshake()
		if err != nil {
			_ = server.Close()
			serverErr <- err
			return
		}
		serverState = tlsConn.ConnectionState()
		_ = tlsConn.Close()
		serverErr <- nil
	}()

	tlsConn := tls.Client(client, ctls)
	require.NoError(t, tlsConn.Handshake())
	clientState := tlsConn.ConnectionState()
	// Drain post-handshake records so TLS 1.3 session tickets enter the cache.
	_, _ = io.Copy(io.Discard, tlsConn)
	_ = tlsConn.Close()
	require.NoError(t, <-serverErr)
	return clientState, serverState
}

func TestClientReloadPublishesNewConfig(t *testing.T) {
	tmpdir := t.TempDir()
	lg, _ := logger.CreateLoggerForTest(t)
	certPath1 := filepath.Join(tmpdir, "c1", "cert")
	keyPath1 := filepath.Join(tmpdir, "c1", "key")
	caPath1 := filepath.Join(tmpdir, "c1", "ca")
	certPath2 := filepath.Join(tmpdir, "c2", "cert")
	keyPath2 := filepath.Join(tmpdir, "c2", "key")
	caPath2 := filepath.Join(tmpdir, "c2", "ca")
	caPath := filepath.Join(tmpdir, "ca")
	require.NoError(t, CreateTLSCertificates(lg, certPath1, keyPath1, caPath1, 2048, DefaultCertExpiration, ""))
	require.NoError(t, CreateTLSCertificates(lg, certPath2, keyPath2, caPath2, 2048, DefaultCertExpiration, ""))
	require.NoError(t, os.WriteFile(caPath, mustReadFile(t, caPath1), 0600))

	serverCert := NewCert(true)
	serverCert.SetConfig(config.TLSConfig{Cert: certPath1, Key: keyPath1})
	serverTLS, err := serverCert.Reload(lg)
	require.NoError(t, err)

	clientCert := NewCert(false)
	clientCert.SetConfig(config.TLSConfig{CA: caPath})
	oldTLS, err := clientCert.Reload(lg)
	require.NoError(t, err)
	clientErr, serverErr := connectWithTLS(oldTLS, serverTLS)
	require.NoError(t, clientErr)
	require.NoError(t, serverErr)

	require.NoError(t, os.WriteFile(caPath, mustReadFile(t, caPath2), 0600))
	newTLS, err := clientCert.Reload(lg)
	require.NoError(t, err)
	require.NotSame(t, oldTLS, newTLS)

	clientErr, serverErr = connectWithTLS(oldTLS, serverTLS)
	require.NoError(t, clientErr)
	require.NoError(t, serverErr)
	clientErr, _ = connectWithTLS(newTLS, serverTLS)
	require.Error(t, clientErr)

	serverCert.SetConfig(config.TLSConfig{Cert: certPath2, Key: keyPath2})
	serverTLS, err = serverCert.Reload(lg)
	require.NoError(t, err)
	clientErr, serverErr = connectWithTLS(newTLS, serverTLS)
	require.NoError(t, clientErr)
	require.NoError(t, serverErr)
	clientErr, _ = connectWithTLS(oldTLS, serverTLS)
	require.Error(t, clientErr)
}

func TestClientVerifiesDNSSAN(t *testing.T) {
	tmpdir := t.TempDir()
	lg, _ := logger.CreateLoggerForTest(t)
	certPEM, keyPEM, caPEM, err := createTempTLSWithSAN(2048, DefaultCertExpiration, "tidb", []string{"tidb.test"}, nil)
	require.NoError(t, err)
	certPath := filepath.Join(tmpdir, "cert")
	keyPath := filepath.Join(tmpdir, "key")
	caPath := filepath.Join(tmpdir, "ca")
	require.NoError(t, os.WriteFile(certPath, certPEM, 0600))
	require.NoError(t, os.WriteFile(keyPath, keyPEM, 0600))
	require.NoError(t, os.WriteFile(caPath, caPEM, 0600))

	serverCert := NewCert(true)
	serverCert.SetConfig(config.TLSConfig{Cert: certPath, Key: keyPath})
	serverTLS, err := serverCert.Reload(lg)
	require.NoError(t, err)

	clientCert := NewCert(false)
	clientCert.SetConfig(config.TLSConfig{CA: caPath})
	clientTLS, err := clientCert.Reload(lg)
	require.NoError(t, err)

	matched := clientTLS.Clone()
	matched.ServerName = "tidb.test"
	clientErr, serverErr := connectWithTLS(matched, serverTLS)
	require.NoError(t, clientErr)
	require.NoError(t, serverErr)

	ipOnly := clientTLS.Clone()
	ipOnly.ServerName = "127.0.0.1"
	clientErr, _ = connectWithTLS(ipOnly, serverTLS)
	require.Error(t, clientErr)
}

func TestClientConfigReloadConcurrentHandshake(t *testing.T) {
	tmpdir := t.TempDir()
	lg, _ := logger.CreateLoggerForTest(t)
	certPath := filepath.Join(tmpdir, "cert")
	keyPath := filepath.Join(tmpdir, "key")
	caPath := filepath.Join(tmpdir, "ca")
	require.NoError(t, CreateTLSCertificates(lg, certPath, keyPath, caPath, 2048, DefaultCertExpiration, ""))

	serverCert := NewCert(true)
	serverCert.SetConfig(config.TLSConfig{Cert: certPath, Key: keyPath})
	serverTLS, err := serverCert.Reload(lg)
	require.NoError(t, err)

	clientCert := NewCert(false)
	clientCert.SetConfig(config.TLSConfig{CA: caPath})
	_, err = clientCert.Reload(lg)
	require.NoError(t, err)

	current := &atomicConfig{}
	cfg, err := clientCert.Reload(lg)
	require.NoError(t, err)
	current.Store(cfg)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 30; i++ {
			next, err := clientCert.Reload(lg)
			require.NoError(t, err)
			current.Store(next)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 30; i++ {
			clientErr, serverErr := connectWithTLS(current.Load(), serverTLS)
			require.NoError(t, clientErr)
			require.NoError(t, serverErr)
		}
	}()
	wg.Wait()
}

type atomicConfig struct {
	cfg atomic.Pointer[tls.Config]
}

func (c *atomicConfig) Store(cfg *tls.Config) {
	c.cfg.Store(cfg)
}

func (c *atomicConfig) Load() *tls.Config {
	return c.cfg.Load()
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return data
}
