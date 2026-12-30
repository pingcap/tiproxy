// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"crypto/tls"
	"strings"
	"time"

	"github.com/pingcap/tiproxy/lib/util/errors"
)

// MaxRSAKeySize is the largest RSA modulus auto-certs will generate.
// Bigger sizes make key generation block for minutes while config reload runs.
const MaxRSAKeySize = 8192

type TLSConfig struct {
	Cert               string   `yaml:"cert,omitempty" toml:"cert,omitempty" json:"cert,omitempty" reloadable:"true"`
	Key                string   `yaml:"key,omitempty" toml:"key,omitempty" json:"key,omitempty" reloadable:"true"`
	CA                 string   `yaml:"ca,omitempty" toml:"ca,omitempty" json:"ca,omitempty" reloadable:"true"`
	MinTLSVersion      string   `yaml:"min-tls-version,omitempty" toml:"min-tls-version,omitempty" json:"min-tls-version,omitempty" reloadable:"true"`
	CertAllowedCN      []string `yaml:"cert-allowed-cn,omitempty" toml:"cert-allowed-cn,omitempty" json:"cert-allowed-cn,omitempty" reloadable:"true"`
	AutoCerts          bool     `yaml:"auto-certs,omitempty" toml:"auto-certs,omitempty" json:"auto-certs,omitempty" reloadable:"true"`
	RSAKeySize         int      `yaml:"rsa-key-size,omitempty" toml:"rsa-key-size,omitempty" json:"rsa-key-size,omitempty" reloadable:"true"`
	AutoExpireDuration string   `yaml:"autocert-expire-duration,omitempty" toml:"autocert-expire-duration,omitempty" json:"autocert-expire-duration,omitempty" reloadable:"true"`
	SkipCA             bool     `yaml:"skip-ca,omitempty" toml:"skip-ca,omitempty" json:"skip-ca,omitempty" reloadable:"true"`
}

func (c TLSConfig) HasCert() bool {
	return !(c.Cert == "" && c.Key == "")
}

func (c TLSConfig) HasCA() bool {
	return c.CA != ""
}

func (s *Security) Check() error {
	fields := []struct {
		name string
		size int
	}{
		{"security.server-tls.rsa-key-size", s.ServerSQLTLS.RSAKeySize},
		{"security.server-http-tls.rsa-key-size", s.ServerHTTPTLS.RSAKeySize},
		{"security.cluster-tls.rsa-key-size", s.ClusterTLS.RSAKeySize},
		{"security.sql-tls.rsa-key-size", s.SQLTLS.RSAKeySize},
	}
	for _, field := range fields {
		// 0 selects the default size. Values below 1024 are raised to 1024 when the key is generated.
		if field.size < 0 || field.size > MaxRSAKeySize {
			return errors.Wrapf(ErrInvalidConfigValue, "invalid %s, must be between 0 and %d", field.name, MaxRSAKeySize)
		}
	}
	tlsFields := []struct {
		name string
		ver  string
	}{
		{"security.server-tls.min-tls-version", s.ServerSQLTLS.MinTLSVersion},
		{"security.server-http-tls.min-tls-version", s.ServerHTTPTLS.MinTLSVersion},
		{"security.cluster-tls.min-tls-version", s.ClusterTLS.MinTLSVersion},
		{"security.sql-tls.min-tls-version", s.SQLTLS.MinTLSVersion},
	}
	for _, field := range tlsFields {
		if _, err := ParseMinTLSVersion(field.ver); err != nil {
			return errors.Wrapf(ErrInvalidConfigValue, "invalid %s %q, must be 1.2 or 1.3", field.name, field.ver)
		}
	}
	expireFields := []struct {
		name string
		raw  string
	}{
		{"security.server-tls.autocert-expire-duration", s.ServerSQLTLS.AutoExpireDuration},
		{"security.server-http-tls.autocert-expire-duration", s.ServerHTTPTLS.AutoExpireDuration},
		{"security.cluster-tls.autocert-expire-duration", s.ClusterTLS.AutoExpireDuration},
		{"security.sql-tls.autocert-expire-duration", s.SQLTLS.AutoExpireDuration},
	}
	for _, field := range expireFields {
		if _, err := ParseAutoExpireDuration(field.raw); err != nil {
			return errors.Wrapf(err, "invalid %s", field.name)
		}
	}
	if len(s.EncryptionPreviousKeyPaths) > 0 && s.EncryptionKeyPath == "" {
		return errors.Wrapf(ErrInvalidConfigValue, "security.encryption-previous-key-paths requires security.encryption-key-path")
	}
	cnFields := []struct {
		name string
		cfg  TLSConfig
	}{
		{"security.server-tls", s.ServerSQLTLS},
		{"security.server-http-tls", s.ServerHTTPTLS},
	}
	for _, field := range cnFields {
		if len(field.cfg.CertAllowedCN) > 0 && !field.cfg.HasCA() {
			return errors.Wrapf(ErrInvalidConfigValue, "%s.cert-allowed-cn requires ca to verify client certificates", field.name)
		}
	}
	return nil
}

// ParseAutoExpireDuration parses autocert-expire-duration.
// An empty value returns 0, which means the 90-day default.
func ParseAutoExpireDuration(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, nil
	}
	dur, err := time.ParseDuration(raw)
	if err != nil || dur <= 0 {
		return 0, errors.Wrapf(ErrInvalidConfigValue, "invalid autocert-expire-duration %q, must be a positive duration such as 72h", raw)
	}
	return dur, nil
}

// ParseMinTLSVersion maps a configured minimum TLS version to a crypto/tls constant.
// An empty value selects TLS 1.2. Versions below 1.2 and unrecognized values are rejected.
func ParseMinTLSVersion(ver string) (uint16, error) {
	if strings.TrimSpace(ver) == "" {
		return tls.VersionTLS12, nil
	}
	switch canonicalMinTLSVersion(ver) {
	case "1.2":
		return tls.VersionTLS12, nil
	case "1.3":
		return tls.VersionTLS13, nil
	default:
		return 0, errors.Wrapf(ErrInvalidConfigValue, "invalid min-tls-version %q, must be 1.2 or 1.3", ver)
	}
}

// canonicalMinTLSVersion strips an optional "TLS" and "v" prefix so "1.2", "v1.2", and "TLSv1.2" match.
func canonicalMinTLSVersion(ver string) string {
	ver = strings.TrimSpace(ver)
	ver = strings.ToLower(ver)
	ver = strings.TrimPrefix(ver, "tls")
	ver = strings.TrimPrefix(ver, "v")
	return ver
}

type Security struct {
	ServerSQLTLS               TLSConfig         `yaml:"server-tls,omitempty" toml:"server-tls,omitempty" json:"server-tls,omitempty"`
	ServerHTTPTLS              TLSConfig         `yaml:"server-http-tls,omitempty" toml:"server-http-tls,omitempty" json:"server-http-tls,omitempty"`
	ClusterTLS                 TLSConfig         `yaml:"cluster-tls,omitempty" toml:"cluster-tls,omitempty" json:"cluster-tls,omitempty"`
	SQLTLS                     TLSConfig         `yaml:"sql-tls,omitempty" toml:"sql-tls,omitempty" json:"sql-tls,omitempty"`
	EncryptionKeyPath          string            `yaml:"encryption-key-path,omitempty" toml:"encryption-key-path,omitempty" json:"encryption-key-path,omitempty" reloadable:"true"`
	EncryptionPreviousKeyPaths []string          `yaml:"encryption-previous-key-paths,omitempty" toml:"encryption-previous-key-paths,omitempty" json:"encryption-previous-key-paths,omitempty" reloadable:"true"`
	RequireBackendTLS          bool              `yaml:"require-backend-tls,omitempty" toml:"require-backend-tls,omitempty" json:"require-backend-tls,omitempty" reloadable:"true"`
	RedactInfoLog              RedactInfoLogType `yaml:"redact-info-log" toml:"redact-info-log" json:"redact-info-log" reloadable:"true"`
}
