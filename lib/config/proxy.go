// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"bytes"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/pingcap/metering_sdk/config"
	"github.com/pingcap/tiproxy/lib/util/errors"
)

var (
	ErrUnsupportedProxyProtocolVersion = errors.New("unsupported proxy protocol version")
	ErrInvalidConfigValue              = errors.New("invalid config value")
)

const DefaultBackendClusterName = "default"

type Config struct {
	Proxy               ProxyServer           `yaml:"proxy,omitempty" toml:"proxy,omitempty" json:"proxy,omitempty"`
	API                 API                   `yaml:"api" toml:"api" json:"api"`
	Workdir             string                `yaml:"workdir,omitempty" toml:"workdir,omitempty" json:"workdir,omitempty" reloadable:"false"`
	Security            Security              `yaml:"security,omitempty" toml:"security,omitempty" json:"security,omitempty"`
	Log                 Log                   `yaml:"log" toml:"log" json:"log"`
	Balance             Balance               `yaml:"balance,omitempty" toml:"balance,omitempty" json:"balance,omitempty"`
	Labels              map[string]string     `yaml:"labels,omitempty" toml:"labels,omitempty" json:"labels,omitempty" reloadable:"true"`
	HA                  HA                    `yaml:"ha,omitempty" toml:"ha,omitempty" json:"ha,omitempty"`
	Metering            config.MeteringConfig `yaml:"metering,omitempty" toml:"metering,omitempty" json:"metering,omitempty" reloadable:"false"`
	TrafficReplay       TrafficReplay         `yaml:"traffic-replay,omitempty" toml:"traffic-replay,omitempty" json:"traffic-replay,omitempty"`
	EnableTrafficReplay bool                  `yaml:"enable-traffic-replay" toml:"enable-traffic-replay" json:"enable-traffic-replay" reloadable:"true"`
}

// TrafficReplay limits where capture and replay may read and write.
// API and command paths stay absolute and must fall under one of AllowedDirs.
type TrafficReplay struct {
	AllowedDirs []string `yaml:"allowed-dirs,omitempty" toml:"allowed-dirs,omitempty" json:"allowed-dirs,omitempty" reloadable:"true"`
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
	// ProxyProtocolNetworks is the real TCP peers allowed to send a PROXY protocol header.
	// Empty accepts any peer. Any other list honors the header only when the peer matches.
	ProxyProtocolNetworks []string `yaml:"proxy-protocol-networks,omitempty" toml:"proxy-protocol-networks,omitempty" json:"proxy-protocol-networks,omitempty" reloadable:"true"`
	// In k8s, the pod terminationGracePeriodSeconds can be set to very long so that these configs can be updated online.
	GracefulWaitBeforeShutdown int `yaml:"graceful-wait-before-shutdown,omitempty" toml:"graceful-wait-before-shutdown,omitempty" json:"graceful-wait-before-shutdown,omitempty" reloadable:"true"`
	GracefulCloseConnTimeout   int `yaml:"graceful-close-conn-timeout" toml:"graceful-close-conn-timeout" json:"graceful-close-conn-timeout" reloadable:"true"`
	// Public and private traffic are metered separately.
	PublicEndpoints []string `yaml:"public-endpoints,omitempty" toml:"public-endpoints,omitempty" json:"public-endpoints,omitempty" reloadable:"true"`
	// BackendClusters represents multiple backend clusters that the proxy can route to. It can be reloaded
	// online.
	BackendClusters []BackendCluster `yaml:"backend-clusters,omitempty" toml:"backend-clusters,omitempty" json:"backend-clusters,omitempty" reloadable:"true"`
	// FailBackendList contains backend pod names or backend addresses (IP:port) that should be drained immediately
	// and excluded from new routing. If the configured list would leave no routeable backend in a routing group,
	// TiProxy ignores the list for that group to keep routing available.
	FailBackendList []string `yaml:"fail-backend-list,omitempty" toml:"fail-backend-list,omitempty" json:"fail-backend-list,omitempty" reloadable:"true"`
	// FailoverTimeout is the grace period in seconds before force closing the remaining connections on failed backends.
	FailoverTimeout int `yaml:"failover-timeout" toml:"failover-timeout" json:"failover-timeout" reloadable:"true"`
}

type ProxyServer struct {
	Addr              string `yaml:"addr" toml:"addr" json:"addr" reloadable:"false"`
	AdvertiseAddr     string `yaml:"advertise-addr,omitempty" toml:"advertise-addr,omitempty" json:"advertise-addr,omitempty" reloadable:"false"`
	PDAddrs           string `yaml:"pd-addrs" toml:"pd-addrs" json:"pd-addrs" reloadable:"false"`
	PortRange         []int  `yaml:"port-range,omitempty" toml:"port-range,omitempty" json:"port-range,omitempty" reloadable:"false"`
	ProxyServerOnline `yaml:",inline" toml:",inline" json:",inline"`
}

type BackendCluster struct {
	Name      string   `yaml:"name,omitempty" toml:"name,omitempty" json:"name,omitempty" reloadable:"true"`
	PDAddrs   string   `yaml:"pd-addrs,omitempty" toml:"pd-addrs,omitempty" json:"pd-addrs,omitempty" reloadable:"true"`
	NSServers []string `yaml:"ns-servers,omitempty" toml:"ns-servers,omitempty" json:"ns-servers,omitempty" reloadable:"true"`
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
	Simple    bool   `yaml:"simple,omitempty" toml:"simple,omitempty" json:"simple,omitempty" reloadable:"false"`
	LogOnline `yaml:",inline" toml:",inline" json:",inline"`
}

type LogFile struct {
	Filename   string `yaml:"filename,omitempty" toml:"filename,omitempty" json:"filename,omitempty" reloadable:"true"`
	MaxSize    int    `yaml:"max-size" toml:"max-size" json:"max-size" reloadable:"true"`
	MaxDays    int    `yaml:"max-days" toml:"max-days" json:"max-days" reloadable:"true"`
	MaxBackups int    `yaml:"max-backups" toml:"max-backups" json:"max-backups" reloadable:"true"`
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

	// Capture and replay stay off until an operator enables them.
	cfg.EnableTrafficReplay = false

	return &cfg
}

func (cfg *Config) Clone() *Config {
	newCfg := *cfg
	newCfg.Labels = maps.Clone(cfg.Labels)
	newCfg.Proxy.PublicEndpoints = slices.Clone(cfg.Proxy.PublicEndpoints)
	newCfg.Proxy.ProxyProtocolNetworks = slices.Clone(cfg.Proxy.ProxyProtocolNetworks)
	newCfg.Proxy.BackendClusters = slices.Clone(cfg.Proxy.BackendClusters)
	newCfg.Proxy.FailBackendList = slices.Clone(cfg.Proxy.FailBackendList)
	newCfg.TrafficReplay.AllowedDirs = slices.Clone(cfg.TrafficReplay.AllowedDirs)
	for i := range newCfg.Proxy.BackendClusters {
		newCfg.Proxy.BackendClusters[i].NSServers = slices.Clone(newCfg.Proxy.BackendClusters[i].NSServers)
	}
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
	if err := cfg.TrafficReplay.Normalize(cfg.Workdir); err != nil {
		return err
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

// Normalize makes each allowed directory a clean absolute path.
// A relative entry is joined onto workdir. An empty list allows no traffic path.
func (r *TrafficReplay) Normalize(workdir string) error {
	if len(r.AllowedDirs) == 0 {
		return nil
	}
	dirs := make([]string, 0, len(r.AllowedDirs))
	for _, dir := range r.AllowedDirs {
		dir = strings.TrimSpace(dir)
		if dir == "" {
			continue
		}
		if strings.Contains(dir, ":") {
			return errors.Wrapf(ErrInvalidConfigValue, "traffic-replay.allowed-dirs must be local directories")
		}
		if !filepath.IsAbs(dir) {
			if workdir == "" {
				return errors.Wrapf(ErrInvalidConfigValue, "traffic-replay.allowed-dirs must be absolute")
			}
			dir = filepath.Join(workdir, dir)
		}
		dirs = append(dirs, filepath.Clean(dir))
	}
	r.AllowedDirs = dirs
	return nil
}

func (cfg *Config) ToBytes() ([]byte, error) {
	b := new(bytes.Buffer)
	err := toml.NewEncoder(b).Encode(cfg)
	return b.Bytes(), errors.WithStack(err)
}

func (cfg *Config) GetIPPort() (ip, port, statusPort string, err error) {
	addrs, err := cfg.Proxy.GetSQLAddrs()
	if err != nil {
		return
	}
	ip, port, err = net.SplitHostPort(addrs[0])
	if err != nil {
		return
	}
	_, statusPort, err = net.SplitHostPort(cfg.API.Addr)
	if err != nil {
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

// GetBackendClusters returns configured backend clusters.
// It keeps backward compatibility for the legacy `proxy.pd-addrs` setting.
func (cfg *Config) GetBackendClusters() []BackendCluster {
	if len(cfg.Proxy.BackendClusters) > 0 {
		return cfg.Proxy.BackendClusters
	}
	if strings.TrimSpace(cfg.Proxy.PDAddrs) == "" {
		return nil
	}
	return []BackendCluster{{
		Name:    DefaultBackendClusterName,
		PDAddrs: cfg.Proxy.PDAddrs,
	}}
}

func (ps *ProxyServer) Check() error {
	if ps.HighMemoryUsageRejectThreshold < 0 || ps.HighMemoryUsageRejectThreshold > 1 {
		return errors.Wrapf(ErrInvalidConfigValue, "invalid proxy.high-memory-usage-reject-threshold")
	}
	if ps.HighMemoryUsageRejectThreshold > 0 && ps.HighMemoryUsageRejectThreshold < 0.5 {
		ps.HighMemoryUsageRejectThreshold = 0.5
	}
	if _, err := ps.GetSQLAddrs(); err != nil {
		return errors.Wrapf(ErrInvalidConfigValue, "invalid proxy.addr or proxy.port-range: %s", err.Error())
	}
	clusterNames := make(map[string]struct{}, len(ps.BackendClusters))
	for i, cluster := range ps.BackendClusters {
		name := strings.TrimSpace(cluster.Name)
		if name == "" {
			return errors.Wrapf(ErrInvalidConfigValue, "proxy.backend-clusters[%d].name is empty", i)
		}
		if _, ok := clusterNames[name]; ok {
			return errors.Wrapf(ErrInvalidConfigValue, "duplicate proxy.backend-clusters name %s", name)
		}
		clusterNames[name] = struct{}{}
		if err := validateAddrList(cluster.PDAddrs, "proxy.backend-clusters.pd-addrs"); err != nil {
			return err
		}
		if _, err := ParseNSServers(cluster.NSServers); err != nil {
			return errors.Wrapf(ErrInvalidConfigValue, "invalid proxy.backend-clusters.ns-servers: %s", err.Error())
		}
	}

	if _, err := ps.ParseProxyProtocolNetworks(); err != nil {
		return err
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

// SplitAddrList splits a comma-separated address list, trims each address, and drops empty entries.
func SplitAddrList(addrs string) []string {
	parts := strings.Split(addrs, ",")
	trimmed := make([]string, 0, len(parts))
	for _, part := range parts {
		addr := strings.TrimSpace(part)
		if addr != "" {
			trimmed = append(trimmed, addr)
		}
	}
	return trimmed
}

func validateAddrList(addrs, field string) error {
	parts := SplitAddrList(addrs)
	if len(parts) == 0 {
		return errors.Wrapf(ErrInvalidConfigValue, "%s is empty", field)
	}
	for _, addr := range parts {
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return errors.Wrapf(ErrInvalidConfigValue, "invalid %s address %s", field, addr)
		}
	}
	return nil
}

func ParseNSServers(nsServers []string) ([]string, error) {
	if len(nsServers) == 0 {
		return nil, nil
	}
	normalized := make([]string, 0, len(nsServers))
	for _, server := range nsServers {
		addr, err := normalizeNSServer(server)
		if err != nil {
			return nil, err
		}
		normalized = append(normalized, addr)
	}
	return normalized, nil
}

func normalizeNSServer(server string) (string, error) {
	host, port, err := net.SplitHostPort(server)
	if err == nil {
		if host == "" {
			return "", errors.Wrapf(ErrInvalidConfigValue, "host is empty")
		}
		portNum, err := strconv.Atoi(port)
		if err != nil || portNum < 1 || portNum > 65535 {
			return "", errors.Wrapf(ErrInvalidConfigValue, "port is invalid")
		}
		return net.JoinHostPort(host, strconv.Itoa(portNum)), nil
	}

	if server == "" {
		return "", errors.Wrapf(ErrInvalidConfigValue, "host is empty")
	}
	if strings.ContainsAny(server, "[]") {
		return "", errors.Wrapf(ErrInvalidConfigValue, "host is invalid")
	}
	return net.JoinHostPort(server, "53"), nil
}

// ParseProxyProtocolNetworks parses proxy.proxy-protocol-networks.
// A nil network list accepts a header from any peer.
func (ps *ProxyServer) ParseProxyProtocolNetworks() (nets []*net.IPNet, err error) {
	if len(ps.ProxyProtocolNetworks) == 0 {
		return nil, nil
	}
	nets = make([]*net.IPNet, 0, len(ps.ProxyProtocolNetworks))
	for i, raw := range ps.ProxyProtocolNetworks {
		item := strings.TrimSpace(raw)
		if item == "" {
			return nil, errors.Wrapf(ErrInvalidConfigValue, "proxy.proxy-protocol-networks[%d] is empty", i)
		}
		cidr, parseErr := parseProxyProtocolNetwork(item)
		if parseErr != nil {
			return nil, errors.Wrapf(ErrInvalidConfigValue, "invalid proxy.proxy-protocol-networks %s: %v", item, parseErr)
		}
		nets = append(nets, cidr)
	}
	return nets, nil
}

func parseProxyProtocolNetwork(item string) (*net.IPNet, error) {
	if strings.Contains(item, "/") {
		if err := rejectEmbeddedIPv4Prefix(item); err != nil {
			return nil, err
		}
		_, cidr, err := net.ParseCIDR(item)
		return cidr, err
	}
	ip := net.ParseIP(item)
	if ip == nil {
		return nil, errors.Errorf("invalid IP %s", item)
	}
	// 4-byte form. "::ffff:192.0.2.123/32" is an IPv6 prefix and is rejected above.
	if v4 := ip.To4(); v4 != nil {
		return &net.IPNet{IP: v4, Mask: net.CIDRMask(32, 32)}, nil
	}
	return &net.IPNet{IP: ip, Mask: net.CIDRMask(128, 128)}, nil
}

// rejectEmbeddedIPv4Prefix rejects a prefix that does not name the IPv4 address
// embedded in the text. ::ffff:192.0.2.123/32 parses as ::/32, and /96 is 0.0.0.0/0.
// ::192.0.2.123 is the same kind of text but is not IPv4-mapped. Prefixes above 96
// still name an IPv4 network, so ParseCIDR can keep those.
func rejectEmbeddedIPv4Prefix(item string) error {
	ipStr, prefixStr, ok := strings.Cut(item, "/")
	if !ok || !strings.Contains(ipStr, ":") {
		return nil
	}
	ip := net.ParseIP(ipStr)
	bits, convErr := strconv.Atoi(prefixStr)
	if ip == nil || convErr != nil || bits > 96 || (ip.To4() == nil && !strings.Contains(ipStr, ".")) {
		return nil
	}
	if ip.To4() != nil && bits == 96 {
		return errors.Errorf("IPv4-mapped /96 is 0.0.0.0/0; use 0.0.0.0/0 to allow every IPv4 peer: %s", item)
	}
	return errors.Errorf("IPv4-embedded IPv6 prefix must be between 97 and 128: %s", item)
}

func (ps *ProxyServer) GetSQLAddrs() ([]string, error) {
	addrs := SplitAddrList(ps.Addr)
	if len(addrs) == 0 {
		if len(ps.PortRange) == 0 {
			return []string{""}, nil
		}
		return nil, errors.Wrapf(ErrInvalidConfigValue, "proxy.addr is empty")
	}
	if len(ps.PortRange) == 0 {
		return addrs, nil
	}
	if len(ps.PortRange) != 2 {
		return nil, errors.Wrapf(ErrInvalidConfigValue, "proxy.port-range must contain exactly two ports")
	}
	start, end := ps.PortRange[0], ps.PortRange[1]
	if start < 1 || start > 65535 || end < 1 || end > 65535 || start > end {
		return nil, errors.Wrapf(ErrInvalidConfigValue, "proxy.port-range is invalid")
	}
	if len(addrs) != 1 {
		return nil, errors.Wrapf(ErrInvalidConfigValue, "proxy.addr must contain exactly one host when proxy.port-range is set")
	}
	host, _, err := net.SplitHostPort(addrs[0])
	if err != nil {
		return nil, errors.Wrapf(ErrInvalidConfigValue, "invalid proxy.addr: %s", err.Error())
	}
	sqlAddrs := make([]string, 0, end-start+1)
	for port := start; port <= end; port++ {
		sqlAddrs = append(sqlAddrs, net.JoinHostPort(host, strconv.Itoa(port)))
	}
	return sqlAddrs, nil
}
