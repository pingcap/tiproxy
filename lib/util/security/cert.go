// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package security

import (
	"crypto/tls"
	"crypto/x509"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/errors"
	"go.uber.org/zap"
)

const (
	// Recreate auto certs this long before they expire.
	// It should be longer than defaultRetryInterval.
	recreateAutoCertAdvance = 24 * time.Hour
)

var emptyCert = new(tls.Certificate)

type CertInfo struct {
	cfg         atomic.Pointer[config.TLSConfig]
	ca          atomic.Pointer[x509.CertPool]
	cert        atomic.Pointer[tls.Certificate]
	autoCertExp atomic.Int64
	// clientTLS is the config handed to callers. Reload keeps this object and
	// replaces RootCAs so etcd, HTTP, and tests that retained it verify with
	// the new CA. crypto/tls reads that field when a handshake starts.
	clientTLS atomic.Pointer[tls.Config]
	server    bool
}

func NewCert(server bool) *CertInfo {
	return &CertInfo{
		server: server,
	}
}

func (ci *CertInfo) Reload(lg *zap.Logger) (tlsConfig *tls.Config, err error) {
	// Some methods to rotate server config:
	// - For certs: customize GetCertificate / GetConfigForClient.
	// - For CA: customize ClientAuth + VerifyPeerCertificate / GetConfigForClient
	// Some methods to rotate client config:
	// - For certs: customize GetClientCertificate
	// - For CA: keep one tls.Config and replace its RootCAs. Name checks use
	//   Config.ServerName, which may be an IP. ConnectionState.ServerName omits
	//   IPs because they are not sent in SNI, so a VerifyConnection callback
	//   cannot see them.
	prevExpireTime := ci.getExpireTime()
	if ci.server {
		lg = lg.With(zap.String("tls", "server"), zap.Any("cfg", ci.cfg.Load()))
		tlsConfig, err = ci.buildServerConfig(lg)
	} else {
		lg = lg.With(zap.String("tls", "client"), zap.Any("cfg", ci.cfg.Load()))
		tlsConfig, err = ci.buildClientConfig(lg)
	}
	if err == nil {
		curExpireTime := ci.getExpireTime()
		if prevExpireTime != curExpireTime {
			lg.Info("update cert expiration", zap.Time("prev", prevExpireTime), zap.Time("cur", curExpireTime))
		}
		if !curExpireTime.IsZero() && time.Now().Add(24*time.Hour).After(curExpireTime) {
			lg.Warn("cert will expire in 24 hours", zap.Time("expire", curExpireTime))
		}
	}
	return tlsConfig, err
}

func (ci *CertInfo) SetConfig(cfg config.TLSConfig) {
	ci.cfg.Store(&cfg)
}

func (ci *CertInfo) getCert(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	return ci.cert.Load(), nil
}

func (ci *CertInfo) getClientCert(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
	cert := ci.cert.Load()
	if cert == nil {
		// GetClientCertificate must return a non-nil Certificate.
		return emptyCert, nil
	}
	return cert, nil
}

func (ci *CertInfo) verifyCA(rawCerts [][]byte) error {
	if len(rawCerts) == 0 {
		// A server asks for a client certificate only when CA is configured.
		// RequestClientCert allows the client to send none; RequireAnyClientCert
		// already rejects that before this callback. The client path rejects a
		// missing server certificate in verifyClientPeer.
		if ci.server {
			return nil
		}
		return errors.New("tls: peer certificate is missing")
	}

	certs := make([]*x509.Certificate, len(rawCerts))
	for i, asn1Data := range rawCerts {
		cert, err := x509.ParseCertificate(asn1Data)
		if err != nil {
			return errors.New("tls: failed to parse certificate from server: " + err.Error())
		}
		certs[i] = cert
	}

	cas := ci.ca.Load()
	if cas == nil {
		cas = x509.NewCertPool()
	}
	opts := x509.VerifyOptions{
		Roots:         cas,
		Intermediates: x509.NewCertPool(),
	}
	if ci.server {
		opts.KeyUsages = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	} else {
		opts.KeyUsages = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	}
	for _, cert := range certs[1:] {
		opts.Intermediates.AddCert(cert)
	}
	_, err := certs[0].Verify(opts)
	return err
}

// verifyClientPeer checks the server certificate after crypto/tls has verified
// the chain and the server name. verifiedChains is nil when that verification
// did not run.
func (ci *CertInfo) verifyClientPeer(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error {
	if len(rawCerts) == 0 {
		return errors.New("tls: peer certificate is missing")
	}
	cfg := ci.cfg.Load()
	if cfg == nil {
		return nil
	}
	return verifyCommonName(cfg.CertAllowedCN, verifiedChains)
}

func verifyCommonName(allowedCN []string, verifiedChains [][]*x509.Certificate) error {
	if len(allowedCN) == 0 {
		return nil
	}
	checkCN := make(map[string]struct{})
	for _, cn := range allowedCN {
		cn = strings.TrimSpace(cn)
		checkCN[cn] = struct{}{}
	}
	for _, chain := range verifiedChains {
		if len(chain) != 0 {
			if _, match := checkCN[chain[0].Subject.CommonName]; match {
				return nil
			}
		}
	}
	return errors.Errorf("peer certificate authentication failed. The Common Name from the peer certificate was not found in the configuration cert-allowed-cn with value: %v", allowedCN)
}

func (ci *CertInfo) buildServerConfig(lg *zap.Logger) (*tls.Config, error) {
	autoCerts := false
	cfg := ci.cfg.Load()
	minVer, err := config.ParseMinTLSVersion(cfg.MinTLSVersion)
	if err != nil {
		return nil, err
	}
	if !cfg.HasCert() {
		if cfg.AutoCerts {
			autoCerts = true
		} else {
			lg.Debug("require certificates to secure clients connections, disable TLS")
			return nil, nil
		}
	}

	tcfg := &tls.Config{
		MinVersion:           minVer,
		GetCertificate:       ci.getCert,
		GetClientCertificate: ci.getClientCert,
		VerifyPeerCertificate: func(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error {
			if err := ci.verifyCA(rawCerts); err != nil {
				return err
			}
			return verifyCommonName(cfg.CertAllowedCN, verifiedChains)
		},
	}

	var certPEM, keyPEM []byte
	var lifetime time.Duration
	if autoCerts {
		if ci.autoCertDue(time.Now()) {
			lifetime, err = autoCertLifetime(cfg.AutoExpireDuration)
			if err != nil {
				return nil, err
			}
			certPEM, keyPEM, _, err = createTempTLS(cfg.RSAKeySize, lifetime, "")
			if err != nil {
				return nil, err
			}
		}
	} else {
		certPEM, err = os.ReadFile(cfg.Cert)
		if err != nil {
			return nil, err
		}
		keyPEM, err = os.ReadFile(cfg.Key)
		if err != nil {
			return nil, err
		}
	}

	if certPEM != nil {
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		ci.cert.Store(&cert)
		// Deadline follows the cert just stored. A failed generation leaves the
		// previous deadline, so the next reload retries. Renew 24h before
		// expiry, or halfway when the lifetime is under 48h.
		if lifetime > 0 {
			lead := min(recreateAutoCertAdvance, lifetime/2)
			ci.autoCertExp.Store(ci.getExpireTime().Add(-lead).Unix())
		}
	}

	if !cfg.HasCA() {
		lg.Debug("no CA, server will not authenticate clients (connection is still secured)")
		return tcfg, nil
	}

	caPEM, err := os.ReadFile(cfg.CA)
	if err != nil {
		return nil, err
	}
	certPool := x509.NewCertPool()
	if !certPool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("failed to append ca certs")
	}
	ci.ca.Store(certPool)

	// RequireAndVerifyClientCert requires ClientCAs to verify client certificates.
	// But the problem is, the ClientCAs in the returned tls.Config can't be updated after reload,
	// which results in connection failure after CA rotation and cert-allowed-cn is set.
	tcfg.ClientCAs = certPool

	if len(cfg.CertAllowedCN) > 0 {
		tcfg.ClientAuth = tls.RequireAndVerifyClientCert
	} else if cfg.SkipCA {
		tcfg.ClientAuth = tls.RequestClientCert
	} else {
		tcfg.ClientAuth = tls.RequireAnyClientCert
	}

	return tcfg, nil
}

func (ci *CertInfo) buildClientConfig(lg *zap.Logger) (*tls.Config, error) {
	cfg := ci.cfg.Load()
	minVer, err := config.ParseMinTLSVersion(cfg.MinTLSVersion)
	if err != nil {
		return nil, err
	}
	if cfg.AutoCerts {
		lg.Warn("specified auto-certs in a client tls config, ignored")
	}

	if !cfg.HasCA() {
		// Drop the published config so a later CA is not written onto a
		// config that no longer verifies.
		ci.clientTLS.Store(nil)
		if cfg.SkipCA {
			// Explicit opt-out. The peer certificate is not checked at all.
			lg.Warn("skip-ca disables server certificate verification; any peer can impersonate the server. Use this only in tests")
			return &tls.Config{
				InsecureSkipVerify: true,
				MinVersion:         minVer,
			}, nil
		}
		lg.Debug("no CA to verify server connections, disable TLS")
		return nil, nil
	}

	caPEM, err := os.ReadFile(cfg.CA)
	if err != nil {
		return nil, err
	}
	certPool := x509.NewCertPool()
	if !certPool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("failed to append ca certs")
	}

	var cert *tls.Certificate
	if cfg.HasCert() {
		loaded, err := tls.LoadX509KeyPair(cfg.Cert, cfg.Key)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		cert = &loaded
	} else {
		lg.Debug("no certificates, server may reject the connection")
	}

	// Publish only after the files load. A failed reload must leave the
	// previous pool in place for callers that still hold clientTLS.
	ci.ca.Store(certPool)
	if cert != nil {
		ci.cert.Store(cert)
	}
	// Reuse the object callers already hold. Replacing RootCAs publishes the
	// new pool to the next handshake. crypto/tls checks Config.ServerName,
	// including IP addresses.
	tcfg := ci.clientTLS.Load()
	if tcfg == nil || tcfg.InsecureSkipVerify {
		tcfg = &tls.Config{
			MinVersion:            minVer,
			GetCertificate:        ci.getCert,
			GetClientCertificate:  ci.getClientCert,
			RootCAs:               certPool,
			VerifyPeerCertificate: ci.verifyClientPeer,
		}
		ci.clientTLS.Store(tcfg)
		return tcfg, nil
	}
	tcfg.MinVersion = minVer
	tcfg.RootCAs = certPool
	return tcfg, nil
}

func autoCertLifetime(raw string) (time.Duration, error) {
	dur, err := config.ParseAutoExpireDuration(raw)
	if dur == 0 && err == nil {
		dur = DefaultCertExpiration
	}
	return dur, err
}

// autoCertDue reports whether the in-memory certificate must be rotated.
// autoCertExp is an in-process hint. Also treat a certificate that is already
// past NotAfter as due, so a stale hint cannot keep an expired cert in use.
func (ci *CertInfo) autoCertDue(now time.Time) bool {
	if time.Unix(ci.autoCertExp.Load(), 0).Before(now) {
		return true
	}
	expire := ci.getExpireTime()
	return !expire.IsZero() && !expire.After(now)
}

func (ci *CertInfo) getExpireTime() time.Time {
	cert := ci.cert.Load()
	if cert == nil {
		return time.Time{}
	}
	cp, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return time.Time{}
	}
	return cp.NotAfter
}
