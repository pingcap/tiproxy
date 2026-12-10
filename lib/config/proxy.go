// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"bytes"
	"crypto/tls"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/pingcap/tiproxy/lib/util/errors"
)

var (
	ErrUnsupportedProxyProtocolVersion = errors.New("unsupported proxy protocol version")
	ErrInvalidConfigValue              = errors.New("invalid config value")
)

// MaxRSAKeySize is the largest RSA modulus auto-certs will generate.
// Bigger sizes make key generation block for minutes while config reload runs.
const MaxRSAKeySize = 8192

type Config struct {
	Proxy               ProxyServer       `yaml:"proxy,omitempty" toml:"proxy,omitempty" json:"proxy,omitempty"`
	API                 API               `yaml:"api" toml:"api" json:"api"`
	Workdir             string            `yaml:"workdir,omitempty" toml:"workdir,omitempty" json:"workdir,omitempty" reloadable:"false"`
	Security            Security          `yaml:"security,omitempty" toml:"security,omitempty" json:"security,omitempty"`
	Log                 Log               `yaml:"log" toml:"log" json:"log"`
	Balance             Balance           `yaml:"balance,omitempty" toml:"balance,omitempty" json:"balance,omitempty"`
	Labels              map[string]string `yaml:"labels,omitempty" toml:"labels,omitempty" json:"labels,omitempty" reloadable:"true"`
	HA                  HA                `yaml:"ha,omitempty" toml:"ha,omitempty" json:"ha,omitempty"`
	EnableTrafficReplay bool              `yaml:"enable-traffic-replay" toml:"enable-traffic-replay" json:"enable-traffic-replay" reloadable:"true"`
}

type KeepAlive struct {
	Enabled bool `yaml:"enabled" toml:"enabled" json:"enabled" reloadable:"true"`
	// Idle, Cnt, and Intvl work only when the connection is idle. User packets interrupt keep-alive.
	// If the peer crashes and sends nothing, the connection is closed within Idle+Cnt*Intvl.
	Idle  time.Duration `yaml:"idle" toml:"idle" json:"idle" reloadable:"true"`
	Cnt   int           `yaml:"cnt" toml:"cnt" json:"cnt" reloadable:"true"`
	Intvl time.Duration `yaml:"intvl" toml:"intvl" json:"intvl" reloadable:"true"`
	// Timeout bounds unacknowledged sends, so TiProxy does not hang after a backend disappears
	// without a RST. On Linux this is TCP_USER_TIMEOUT. A non-zero value replaces Cnt and includes
	// Idle, so it must be at least Idle+Cnt*Intvl; a smaller value is raised to that budget.
	// After the backend disappears, the health check fails and connections switch to the
	// unhealthy keepalive timeout.
	Timeout time.Duration `yaml:"timeout" toml:"timeout" json:"timeout" reloadable:"true"`
}

type ProxyServerOnline struct {
	MaxConnections                 uint64    `yaml:"max-connections,omitempty" toml:"max-connections,omitempty" json:"max-connections,omitempty" reloadable:"true"`
	HighMemoryUsageRejectThreshold float64   `yaml:"high-memory-usage-reject-threshold" toml:"high-memory-usage-reject-threshold" json:"high-memory-usage-reject-threshold" reloadable:"true"`
	ConnBufferSize                 int       `yaml:"conn-buffer-size,omitempty" toml:"conn-buffer-size,omitempty" json:"conn-buffer-size,omitempty" reloadable:"true"`
	FrontendKeepalive              KeepAlive `yaml:"frontend-keepalive" toml:"frontend-keepalive" json:"frontend-keepalive"`
	// BackendHealthyKeepalive applies when the observer treats the backend as healthy.
	// The config values should be conservative to save CPU and tolerate network fluctuation.
	BackendHealthyKeepalive KeepAlive `yaml:"backend-healthy-keepalive" toml:"backend-healthy-keepalive" json:"backend-healthy-keepalive"`
	// BackendUnhealthyKeepalive applies when the observer treats the backend as unhealthy.
	// The config values can be aggressive because the backend may stop anytime.
	BackendUnhealthyKeepalive KeepAlive `yaml:"backend-unhealthy-keepalive" toml:"backend-unhealthy-keepalive" json:"backend-unhealthy-keepalive"`
	ProxyProtocol             string    `yaml:"proxy-protocol,omitempty" toml:"proxy-protocol,omitempty" json:"proxy-protocol,omitempty" reloadable:"true"`
	// In k8s, the pod terminationGracePeriodSeconds can be set to very long so that these configs can be updated online.
	GracefulWaitBeforeShutdown int `yaml:"graceful-wait-before-shutdown,omitempty" toml:"graceful-wait-before-shutdown,omitempty" json:"graceful-wait-before-shutdown,omitempty" reloadable:"true"`
	GracefulCloseConnTimeout   int `yaml:"graceful-close-conn-timeout" toml:"graceful-close-conn-timeout" json:"graceful-close-conn-timeout" reloadable:"true"`
	// FailBackendList contains backend pod names or backend addresses (IP:port) that should be drained immediately
	// and excluded from new routing. If the configured list would leave no routeable backend,
	// TiProxy ignores the list to keep routing available.
	FailBackendList []string `yaml:"fail-backend-list,omitempty" toml:"fail-backend-list,omitempty" json:"fail-backend-list,omitempty" reloadable:"true"`
	// FailoverTimeout is the grace period in seconds before force closing the remaining connections on failed backends.
	FailoverTimeout int `yaml:"failover-timeout" toml:"failover-timeout" json:"failover-timeout" reloadable:"true"`
}

type ProxyServer struct {
	Addr              string `yaml:"addr" toml:"addr" json:"addr" reloadable:"false"`
	AdvertiseAddr     string `yaml:"advertise-addr,omitempty" toml:"advertise-addr,omitempty" json:"advertise-addr,omitempty" reloadable:"false"`
	PDAddrs           string `yaml:"pd-addrs" toml:"pd-addrs" json:"pd-addrs" reloadable:"false"`
	ProxyServerOnline `yaml:",inline" toml:",inline" json:",inline"`
}

type API struct {
	Addr          string `yaml:"addr" toml:"addr" json:"addr" reloadable:"false"`
	ProxyProtocol string `yaml:"proxy-protocol,omitempty" toml:"proxy-protocol,omitempty" json:"proxy-protocol,omitempty" reloadable:"false"`
}

type LogOnline struct {
	Level   string  `yaml:"level" toml:"level" json:"level" reloadable:"true"`
	LogFile LogFile `yaml:"log-file" toml:"log-file" json:"log-file"`
}

type Log struct {
	Encoder   string `yaml:"encoder" toml:"encoder" json:"encoder" reloadable:"false"`
	LogOnline `yaml:",inline" toml:",inline" json:",inline"`
}

type LogFile struct {
	Filename   string `yaml:"filename,omitempty" toml:"filename,omitempty" json:"filename,omitempty" reloadable:"true"`
	MaxSize    int    `yaml:"max-size" toml:"max-size" json:"max-size" reloadable:"true"`
	MaxDays    int    `yaml:"max-days" toml:"max-days" json:"max-days" reloadable:"true"`
	MaxBackups int    `yaml:"max-backups" toml:"max-backups" json:"max-backups" reloadable:"true"`
}

type TLSConfig struct {
	Cert               string `yaml:"cert,omitempty" toml:"cert,omitempty" json:"cert,omitempty" reloadable:"true"`
	Key                string `yaml:"key,omitempty" toml:"key,omitempty" json:"key,omitempty" reloadable:"true"`
	CA                 string `yaml:"ca,omitempty" toml:"ca,omitempty" json:"ca,omitempty" reloadable:"true"`
	MinTLSVersion      string `yaml:"min-tls-version,omitempty" toml:"min-tls-version,omitempty" json:"min-tls-version,omitempty" reloadable:"true"`
	AutoCerts          bool   `yaml:"auto-certs,omitempty" toml:"auto-certs,omitempty" json:"auto-certs,omitempty" reloadable:"true"`
	RSAKeySize         int    `yaml:"rsa-key-size,omitempty" toml:"rsa-key-size,omitempty" json:"rsa-key-size,omitempty" reloadable:"true"`
	AutoExpireDuration string `yaml:"autocert-expire-duration,omitempty" toml:"autocert-expire-duration,omitempty" json:"autocert-expire-duration,omitempty" reloadable:"true"`
	SkipCA             bool   `yaml:"skip-ca,omitempty" toml:"skip-ca,omitempty" json:"skip-ca,omitempty" reloadable:"true"`
}

func (c TLSConfig) HasCert() bool {
	return c.Cert != "" || c.Key != ""
}

func (c TLSConfig) HasCA() bool {
	return c.CA != ""
}

type Security struct {
	ServerSQLTLS      TLSConfig         `yaml:"server-tls,omitempty" toml:"server-tls,omitempty" json:"server-tls,omitempty"`
	ServerHTTPTLS     TLSConfig         `yaml:"server-http-tls,omitempty" toml:"server-http-tls,omitempty" json:"server-http-tls,omitempty"`
	ClusterTLS        TLSConfig         `yaml:"cluster-tls,omitempty" toml:"cluster-tls,omitempty" json:"cluster-tls,omitempty"`
	SQLTLS            TLSConfig         `yaml:"sql-tls,omitempty" toml:"sql-tls,omitempty" json:"sql-tls,omitempty"`
	RedactInfoLog     RedactInfoLogType `yaml:"redact-info-log" toml:"redact-info-log" json:"redact-info-log" reloadable:"true"`
	RequireBackendTLS bool              `yaml:"require-backend-tls,omitempty" toml:"require-backend-tls,omitempty" json:"require-backend-tls,omitempty" reloadable:"true"`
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
	return nil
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

type HA struct {
	// VirtualIP is the floating service address managed by TiProxy.
	// It is expected to use a host route such as /32 so only the elected node
	// answers for the VIP itself.
	VirtualIP string `yaml:"virtual-ip,omitempty" toml:"virtual-ip,omitempty" json:"virtual-ip,omitempty" reloadable:"false"`
	// Interface is the local NIC that binds VirtualIP and sends GARP from.
	Interface string `yaml:"interface,omitempty" toml:"interface,omitempty" json:"interface,omitempty" reloadable:"false"`
	// GARPBurstCount is the number of GARP packets sent immediately after the
	// new owner binds the VIP. A small burst makes takeover visible quickly even
	// if the first packet is dropped by the host, bond driver, or upstream device.
	GARPBurstCount int `yaml:"garp-burst-count,omitempty" toml:"garp-burst-count,omitempty" json:"garp-burst-count,omitempty" reloadable:"false"`
	// GARPRefreshCount controls the number of follow-up bursts after
	// takeover. It is used to refresh stale neighbor caches for a bounded window
	// after failover instead of emitting high-rate GARP forever.
	GARPRefreshCount int `yaml:"garp-refresh-count" toml:"garp-refresh-count" json:"garp-refresh-count" reloadable:"false"`
}

func DefaultKeepAlive() (frontend, backendHealthy, backendUnhealthy KeepAlive) {
	frontend.Enabled = true
	backendHealthy.Enabled = true
	backendHealthy.Idle = 60 * time.Second
	backendHealthy.Cnt = 5
	backendHealthy.Intvl = 3 * time.Second
	backendHealthy.Timeout = backendHealthy.Idle + time.Duration(backendHealthy.Cnt)*backendHealthy.Intvl
	backendUnhealthy.Enabled = true
	backendUnhealthy.Idle = 10 * time.Second
	backendUnhealthy.Cnt = 5
	backendUnhealthy.Intvl = 1 * time.Second
	backendUnhealthy.Timeout = backendUnhealthy.Idle + time.Duration(backendUnhealthy.Cnt)*backendUnhealthy.Intvl
	return
}

func NewConfig() *Config {
	var cfg Config

	cfg.Proxy.Addr = "0.0.0.0:6000"
	cfg.Proxy.FrontendKeepalive, cfg.Proxy.BackendHealthyKeepalive, cfg.Proxy.BackendUnhealthyKeepalive = DefaultKeepAlive()
	cfg.Proxy.HighMemoryUsageRejectThreshold = 0.8
	cfg.Proxy.PDAddrs = "127.0.0.1:2379"
	cfg.Proxy.GracefulCloseConnTimeout = 15
	cfg.Proxy.FailoverTimeout = 60

	cfg.API.Addr = "0.0.0.0:3080"

	cfg.Log.Level = "info"
	cfg.Log.Encoder = "tidb"
	cfg.Log.LogFile.MaxSize = 300
	cfg.Log.LogFile.MaxDays = 3
	cfg.Log.LogFile.MaxBackups = 3

	cfg.Security.SQLTLS.MinTLSVersion = "1.2"
	cfg.Security.ServerSQLTLS.MinTLSVersion = "1.2"
	cfg.Security.ServerHTTPTLS.MinTLSVersion = "1.2"
	cfg.Security.ClusterTLS.MinTLSVersion = "1.2"
	cfg.Security.RedactInfoLog = RedactInfoLogOn

	cfg.Balance = DefaultBalance()

	// Match the common VRRP-style default of sending a small burst immediately
	// after takeover, then keep refreshing for a short period. The refresh helps
	// upstream devices overwrite stale VIP->MAC entries after an abnormal owner
	// handover.
	cfg.HA.GARPBurstCount = 5
	cfg.HA.GARPRefreshCount = 30

	cfg.EnableTrafficReplay = true

	return &cfg
}

func (cfg *Config) Clone() *Config {
	newCfg := *cfg
	newCfg.Labels = maps.Clone(cfg.Labels)
	newCfg.Proxy.FailBackendList = slices.Clone(cfg.Proxy.FailBackendList)
	return &newCfg
}

func (cfg *Config) Check() error {
	if cfg.Workdir == "" {
		d, err := os.Getwd()
		if err != nil {
			return errors.WithStack(err)
		}
		cfg.Workdir = filepath.Clean(filepath.Join(d, "work"))
	}

	switch cfg.Proxy.ProxyProtocol {
	case "v2":
	case "":
	default:
		return errors.Wrapf(ErrUnsupportedProxyProtocolVersion, "%s", cfg.Proxy.ProxyProtocol)
	}

	if cfg.Proxy.ConnBufferSize > 0 && (cfg.Proxy.ConnBufferSize > 16*1024*1024 || cfg.Proxy.ConnBufferSize < 1024) {
		return errors.Wrapf(ErrInvalidConfigValue, "conn-buffer-size must be between 1K and 16M")
	}
	if err := cfg.Proxy.Check(); err != nil {
		return err
	}

	if err := cfg.Balance.Check(); err != nil {
		return err
	}
	if err := cfg.Security.Check(); err != nil {
		return err
	}
	if cfg.HA.GARPBurstCount < 0 {
		return errors.Wrapf(ErrInvalidConfigValue, "ha.garp-burst-count must be greater than or equal to 0")
	}
	if cfg.HA.GARPBurstCount == 0 {
		cfg.HA.GARPBurstCount = 1
	}
	if cfg.HA.GARPRefreshCount < 0 {
		return errors.Wrapf(ErrInvalidConfigValue, "ha.garp-refresh-count must be greater than or equal to 0")
	}

	return nil
}

func (ps *ProxyServer) Check() error {
	if ps.HighMemoryUsageRejectThreshold < 0 || ps.HighMemoryUsageRejectThreshold > 1 {
		return errors.Wrapf(ErrInvalidConfigValue, "invalid proxy.high-memory-usage-reject-threshold")
	}
	if ps.HighMemoryUsageRejectThreshold > 0 && ps.HighMemoryUsageRejectThreshold < 0.5 {
		ps.HighMemoryUsageRejectThreshold = 0.5
	}
	if ps.FailoverTimeout < 0 {
		return errors.Wrapf(ErrInvalidConfigValue, "proxy.failover-timeout must be greater than or equal to 0")
	}
	failBackends := ps.FailBackendList[:0]
	failBackendSet := make(map[string]struct{}, len(ps.FailBackendList))
	for i, backendName := range ps.FailBackendList {
		backendName = strings.TrimSpace(backendName)
		if backendName == "" {
			return errors.Wrapf(ErrInvalidConfigValue, "proxy.fail-backend-list[%d] is empty", i)
		}
		if _, ok := failBackendSet[backendName]; ok {
			continue
		}
		failBackendSet[backendName] = struct{}{}
		failBackends = append(failBackends, backendName)
	}
	ps.FailBackendList = failBackends
	return nil
}

func (cfg *Config) ToBytes() ([]byte, error) {
	b := new(bytes.Buffer)
	err := toml.NewEncoder(b).Encode(cfg)
	return b.Bytes(), errors.WithStack(err)
}

func (cfg *Config) GetIPPort() (ip, port, statusPort string, err error) {
	addrs := strings.Split(cfg.Proxy.Addr, ",")
	ip, port, err = net.SplitHostPort(addrs[0])
	if err != nil {
		err = errors.WithStack(err)
		return
	}
	_, statusPort, err = net.SplitHostPort(cfg.API.Addr)
	if err != nil {
		err = errors.WithStack(err)
		return
	}
	// AdvertiseAddr may be a DNS in k8s and certificate SAN typically contains DNS but not IP.
	if len(cfg.Proxy.AdvertiseAddr) > 0 {
		ip = cfg.Proxy.AdvertiseAddr
	} else {
		// reporting a non unicast IP makes no sense, try to find one
		// loopback/linklocal-unicast are not global unicast IP, but are valid local unicast IP
		if pip := net.ParseIP(ip); ip == "" || pip.Equal(net.IPv4bcast) || pip.IsUnspecified() || pip.IsMulticast() {
			if addrs, err := net.InterfaceAddrs(); err == nil {
				for _, address := range addrs {
					if ipnet, ok := address.(*net.IPNet); ok && ipnet.IP.IsGlobalUnicast() {
						ipStr := ipnet.IP.String()
						// filter virtual IP
						if !strings.HasPrefix(cfg.HA.VirtualIP, ipStr) {
							ip = ipStr
							break
						}
					}
				}
			}
		}
	}
	return
}
