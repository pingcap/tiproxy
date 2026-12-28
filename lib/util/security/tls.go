// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package security

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/errors"
	"go.uber.org/zap"
)

const DefaultCertExpiration = 24 * 90 * time.Hour

// minRSAKeySize is the smallest modulus auto-certs will generate.
// Smaller requests are raised so a config cannot mint a 1024-bit key.
const minRSAKeySize = 2048

func CreateTLSCertificates(logger *zap.Logger, certpath, keypath, capath string, rsaKeySize int, expiration time.Duration, commonName string) error {
	logger = logger.With(zap.String("cert", certpath), zap.String("key", keypath), zap.String("ca", capath), zap.Int("rsaKeySize", rsaKeySize))

	_, e1 := os.Stat(certpath)
	_, e2 := os.Stat(keypath)
	if errors.Is(e1, os.ErrExist) || errors.Is(e2, os.ErrExist) {
		logger.Info("either cert or key exists")
		return nil
	}

	if capath != "" {
		_, e3 := os.Stat(capath)
		if errors.Is(e3, os.ErrExist) {
			logger.Info("ca exists")
			return nil
		}
	}

	if err := os.MkdirAll(filepath.Dir(keypath), 0755); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(certpath), 0755); err != nil {
		return err
	}
	if capath != "" {
		if err := os.MkdirAll(filepath.Dir(capath), 0755); err != nil {
			return err
		}
	}

	certPEM, keyPEM, caPEM, err := createTempTLS(rsaKeySize, expiration, commonName)
	if err != nil {
		return err
	}

	if err := os.WriteFile(certpath, certPEM, 0600); err != nil {
		return err
	}
	if err := os.WriteFile(keypath, keyPEM, 0600); err != nil {
		return err
	}
	if capath != "" {
		if err := os.WriteFile(capath, caPEM, 0600); err != nil {
			return err
		}
	}

	logger.Info("TLS Certificates created")
	return nil
}

func createTempTLS(rsaKeySize int, expiration time.Duration, commonName string) ([]byte, []byte, []byte, error) {
	return createTempTLSWithSAN(rsaKeySize, expiration, commonName, nil, []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback})
}

func createTempTLSWithSAN(rsaKeySize int, expiration time.Duration, commonName string, dnsNames []string, ips []net.IP) ([]byte, []byte, []byte, error) {
	if rsaKeySize > config.MaxRSAKeySize {
		return nil, nil, nil, errors.Errorf("rsa key size %d exceeds maximum %d", rsaKeySize, config.MaxRSAKeySize)
	}
	if rsaKeySize <= 0 {
		rsaKeySize = 4096
	} else if rsaKeySize < minRSAKeySize {
		rsaKeySize = minRSAKeySize
	}

	caSerial, err := randomSerialNumber()
	if err != nil {
		return nil, nil, nil, err
	}
	caKeyID, err := randomSubjectKeyID()
	if err != nil {
		return nil, nil, nil, err
	}
	// set up our CA certificate
	ca := &x509.Certificate{
		SerialNumber: caSerial,
		SubjectKeyId: caKeyID,
		Subject: pkix.Name{
			Organization:  []string{"Company, INC."},
			Country:       []string{"US"},
			Province:      []string{""},
			Locality:      []string{"San Francisco"},
			StreetAddress: []string{"Golden Gate Bridge"},
			PostalCode:    []string{"94016"},
		},
		NotBefore:             time.Now(),
		NotAfter:              time.Now().Add(expiration),
		IsCA:                  true,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}

	// create our private and public key
	caPrivKey, err := rsa.GenerateKey(rand.Reader, rsaKeySize)
	if err != nil {
		return nil, nil, nil, err
	}

	// create the CA
	caBytes, err := x509.CreateCertificate(rand.Reader, ca, ca, &caPrivKey.PublicKey, caPrivKey)
	if err != nil {
		return nil, nil, nil, err
	}

	// pem encode
	caPEM := new(bytes.Buffer)
	if err := pem.Encode(caPEM, &pem.Block{
		Type:  "CERTIFICATE",
		Bytes: caBytes,
	}); err != nil {
		return nil, nil, nil, err
	}

	certSerial, err := randomSerialNumber()
	if err != nil {
		return nil, nil, nil, err
	}
	certKeyID, err := randomSubjectKeyID()
	if err != nil {
		return nil, nil, nil, err
	}
	// set up our server certificate
	cert := &x509.Certificate{
		SerialNumber: certSerial,
		Subject: pkix.Name{
			Organization:  []string{"Company, INC."},
			Country:       []string{"US"},
			Province:      []string{""},
			Locality:      []string{"San Francisco"},
			StreetAddress: []string{"Golden Gate Bridge"},
			PostalCode:    []string{"94016"},
			CommonName:    commonName,
		},
		DNSNames:     dnsNames,
		IPAddresses:  ips,
		NotBefore:    time.Now(),
		NotAfter:     time.Now().Add(expiration),
		SubjectKeyId: certKeyID,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}

	certPrivKey, err := rsa.GenerateKey(rand.Reader, rsaKeySize)
	if err != nil {
		return nil, nil, nil, err
	}

	certBytes, err := x509.CreateCertificate(rand.Reader, cert, ca, &certPrivKey.PublicKey, caPrivKey)
	if err != nil {
		return nil, nil, nil, err
	}

	certPEM := new(bytes.Buffer)
	if err := pem.Encode(certPEM, &pem.Block{
		Type:  "CERTIFICATE",
		Bytes: certBytes,
	}); err != nil {
		return nil, nil, nil, err
	}

	keyPEM := new(bytes.Buffer)
	if err := pem.Encode(keyPEM, &pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(certPrivKey),
	}); err != nil {
		return nil, nil, nil, err
	}

	return certPEM.Bytes(), keyPEM.Bytes(), caPEM.Bytes(), nil
}

func randomSerialNumber() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, err
	}
	if serial.Sign() == 0 {
		serial = big.NewInt(1)
	}
	return serial, nil
}

func randomSubjectKeyID() ([]byte, error) {
	id := make([]byte, 20)
	if _, err := rand.Read(id); err != nil {
		return nil, err
	}
	return id, nil
}

// CreateTLSConfigForTest is from https://gist.github.com/shaneutt/5e1995295cff6721c89a71d13a71c251.
func CreateTLSConfigForTest() (serverTLSConf *tls.Config, clientTLSConf *tls.Config, err error) {
	certPEM, keyPEM, caPEM, uerr := createTempTLS(1024, DefaultCertExpiration, "")
	if uerr != nil {
		err = uerr
		return
	}

	serverCert, uerr := tls.X509KeyPair(certPEM, keyPEM)
	if uerr != nil {
		err = uerr
		return
	}

	serverTLSConf = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{serverCert},
	}

	certpool := x509.NewCertPool()
	certpool.AppendCertsFromPEM(caPEM)
	clientTLSConf = &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true,
		RootCAs:            certpool,
	}

	return
}

func BuildClientTLSConfig(logger *zap.Logger, cfg config.TLSConfig) (*tls.Config, error) {
	logger = logger.With(zap.String("tls", "client"))
	minVer, err := config.ParseMinTLSVersion(cfg.MinTLSVersion)
	if err != nil {
		return nil, err
	}
	if !cfg.HasCA() {
		if cfg.SkipCA {
			logger.Warn("skip-ca disables server certificate verification; any peer can impersonate the server. Use this only in tests")
			return &tls.Config{
				InsecureSkipVerify: true,
				MinVersion:         minVer,
			}, nil
		}
		logger.Info("no CA to verify server connections, disable TLS")
		return nil, nil
	}

	tcfg := &tls.Config{
		MinVersion: minVer,
	}
	tcfg.RootCAs = x509.NewCertPool()
	certBytes, err := os.ReadFile(cfg.CA)
	if err != nil {
		return nil, errors.Errorf("failed to read CA: %w", err)
	}
	if !tcfg.RootCAs.AppendCertsFromPEM(certBytes) {
		return nil, errors.Errorf("failed to append CA")
	}

	if !cfg.HasCert() {
		logger.Info("no certificates, server may reject the connection")
		return tcfg, nil
	}
	cert, err := tls.LoadX509KeyPair(cfg.Cert, cfg.Key)
	if err != nil {
		return nil, errors.Errorf("failed to load certs for: %w", err)
	}
	tcfg.Certificates = append(tcfg.Certificates, cert)

	return tcfg, nil
}
