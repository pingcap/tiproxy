// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/BurntSushi/toml"
	mconfig "github.com/pingcap/metering_sdk/config"
	"github.com/pingcap/metering_sdk/storage"
	"github.com/pingcap/tiproxy/lib/util/sys"
	"github.com/stretchr/testify/require"
)

var testProxyConfig = Config{
	Workdir: "./wd",
	Proxy: ProxyServer{
		Addr:    "0.0.0.0:4000",
		PDAddrs: "127.0.0.1:4089",
		ProxyServerOnline: ProxyServerOnline{
			MaxConnections:                 1,
			HighMemoryUsageRejectThreshold: 0.9,
			FrontendKeepalive:              KeepAlive{Enabled: true},
			ProxyProtocol:                  "v2",
			GracefulWaitBeforeShutdown:     10,
			FailBackendList:                []string{"db-tidb-0", "db-tidb-1"},
			FailoverTimeout:                60,
			ConnBufferSize:                 32 * 1024,
			BackendClusters: []BackendCluster{
				{
					Name:      "cluster-a",
					PDAddrs:   "127.0.0.1:12379,127.0.0.1:22379",
					NSServers: []string{"10.0.0.2", "10.0.0.3"},
				},
				{
					Name:      "cluster-b",
					PDAddrs:   "127.0.0.1:32379",
					NSServers: []string{"10.0.0.4"},
				},
			},
		},
	},
	API: API{
		Addr: "0.0.0.0:3080",
	},
	Log: Log{
		Encoder: "tidb",
		LogOnline: LogOnline{
			Level: "info",
			LogFile: LogFile{
				Filename:   ".",
				MaxSize:    10,
				MaxDays:    1,
				MaxBackups: 1,
			},
		},
	},
	Security: Security{
		ServerSQLTLS: TLSConfig{
			CA:        "a",
			Cert:      "b",
			Key:       "c",
			AutoCerts: true,
		},
		ServerHTTPTLS: TLSConfig{
			CA:        "a",
			Cert:      "b",
			Key:       "c",
			AutoCerts: true,
		},
		ClusterTLS: TLSConfig{
			CA:     "a",
			SkipCA: true,
			Cert:   "b",
			Key:    "c",
		},
		SQLTLS: TLSConfig{
			CA:                 "a",
			RSAKeySize:         0,
			AutoExpireDuration: "72h",
			SkipCA:             true,
			Cert:               "b",
			Key:                "c",
		},
		RequireBackendTLS: true,
	},
	HA: HA{
		VirtualIP:        "10.10.10.10/32",
		Interface:        "eth0",
		GARPBurstCount:   5,
		GARPRefreshCount: 30,
	},
	Metering: mconfig.MeteringConfig{
		Type:     storage.ProviderTypeAzure,
		Bucket:   "metering-container",
		Prefix:   "tiproxy/metering",
		Endpoint: "https://account.blob.core.windows.net",
		Azure: &mconfig.MeteringAzureConfig{
			AccountName: "account",
			SASToken:    "sig=example",
		},
	},
}

func TestDefaultHighMemoryUsageRejectThreshold(t *testing.T) {
	cfg := NewConfig()
	require.Equal(t, 0.8, cfg.Proxy.HighMemoryUsageRejectThreshold)
}

func TestTrafficReplayAllowedDirs(t *testing.T) {
	cfg := NewConfig()
	require.False(t, cfg.EnableTrafficReplay)
	require.NoError(t, cfg.Check())
	require.Empty(t, cfg.TrafficReplay.AllowedDirs)

	cfg.TrafficReplay.AllowedDirs = []string{" captures ", "/data/replay", ""}
	require.NoError(t, cfg.Check())
	require.Equal(t, []string{filepath.Join(cfg.Workdir, "captures"), "/data/replay"}, cfg.TrafficReplay.AllowedDirs)

	cfg.TrafficReplay.AllowedDirs = []string{"s3://bucket/prefix"}
	require.Error(t, cfg.Check())

	cloned := cfg.Clone()
	cloned.TrafficReplay.AllowedDirs[0] = "changed"
	require.NotEqual(t, cfg.TrafficReplay.AllowedDirs[0], cloned.TrafficReplay.AllowedDirs[0])
}

func TestProxyConfig(t *testing.T) {
	data1, err := testProxyConfig.ToBytes()
	require.NoError(t, err)
	var cfg Config
	err = toml.Unmarshal(data1, &cfg)
	require.NoError(t, err)
	data2, err := cfg.ToBytes()
	require.NoError(t, err)
	require.Equal(t, data1, data2)
}

func TestConfigZeroValueOverridesRoundTrip(t *testing.T) {
	cfg := NewConfig()
	cfg.Proxy.Addr = ""
	cfg.Proxy.PDAddrs = ""
	cfg.Proxy.HighMemoryUsageRejectThreshold = 0
	cfg.Proxy.GracefulCloseConnTimeout = 0
	cfg.Proxy.FailoverTimeout = 0
	cfg.Proxy.FrontendKeepalive = KeepAlive{}
	cfg.Proxy.BackendHealthyKeepalive = KeepAlive{}
	cfg.Proxy.BackendUnhealthyKeepalive = KeepAlive{}
	cfg.API.Addr = ""
	cfg.Log.Level = ""
	cfg.Log.Encoder = ""
	cfg.Log.LogFile.MaxSize = 0
	cfg.Log.LogFile.MaxDays = 0
	cfg.Log.LogFile.MaxBackups = 0
	cfg.Balance.Health.Enabled = false
	cfg.Balance.Memory.Enabled = false
	cfg.Balance.CPU.Enabled = false
	cfg.Balance.Location.Enabled = false
	cfg.HA.GARPRefreshCount = 0
	cfg.EnableTrafficReplay = false
	require.NoError(t, cfg.Check())

	t.Run("toml", func(t *testing.T) {
		data, err := cfg.ToBytes()
		require.NoError(t, err)
		require.Contains(t, string(data), "min-balance-usage = 0.0")
		require.Contains(t, string(data), "max-usage-gap = 1.0")
		decoded := NewConfig()
		require.NoError(t, toml.Unmarshal(data, decoded))
		require.Equal(t, cfg, decoded)
	})

	t.Run("json", func(t *testing.T) {
		data, err := json.Marshal(cfg)
		require.NoError(t, err)
		require.Contains(t, string(data), `"min-balance-usage":0`)
		require.Contains(t, string(data), `"max-usage-gap":1`)
		decoded := NewConfig()
		require.NoError(t, json.Unmarshal(data, decoded))
		require.Equal(t, cfg, decoded)
	})
}

func TestProxyConfigCOS(t *testing.T) {
	data := []byte(`
[metering]
type = "cos"
region = "ap-beijing"
bucket = "metering-1234567890"
prefix = "tiproxy/metering"

[metering.cos]
assume-role-arn = "qcs::cam::uin/1234567890:roleName/metering"
access-key = "access-key"
secret-access-key = "secret-access-key"
session-token = "session-token"
`)
	var cfg Config
	require.NoError(t, toml.Unmarshal(data, &cfg))
	require.Equal(t, mconfig.MeteringConfig{
		Type:   storage.ProviderTypeCOS,
		Region: "ap-beijing",
		Bucket: "metering-1234567890",
		Prefix: "tiproxy/metering",
		COS: &mconfig.MeteringCOSConfig{
			AssumeRoleARN:   "qcs::cam::uin/1234567890:roleName/metering",
			AccessKey:       "access-key",
			SecretAccessKey: "secret-access-key",
			SessionToken:    "session-token",
		},
	}, cfg.Metering)

	providerCfg := cfg.Metering.ToProviderConfig()
	require.Equal(t, storage.ProviderTypeCOS, providerCfg.Type)
	require.Equal(t, "ap-beijing", providerCfg.Region)
	require.Equal(t, "metering-1234567890", providerCfg.Bucket)
	require.Equal(t, "tiproxy/metering", providerCfg.Prefix)
	require.Equal(t, &storage.COSConfig{
		AssumeRoleARN:   "qcs::cam::uin/1234567890:roleName/metering",
		AccessKey:       "access-key",
		SecretAccessKey: "secret-access-key",
		SessionToken:    "session-token",
	}, providerCfg.COS)
}

func TestProxyConfigTOS(t *testing.T) {
	data := []byte(`
[metering]
type = "tos"
region = "cn-beijing"
bucket = "metering-bucket"
prefix = "tiproxy/metering"

[metering.tos]
assume-role-arn = "trn:iam::1234567890:role/metering"
access-key = "access-key"
secret-access-key = "secret-access-key"
session-token = "session-token"
`)
	var cfg Config
	require.NoError(t, toml.Unmarshal(data, &cfg))
	require.Equal(t, mconfig.MeteringConfig{
		Type:   storage.ProviderTypeTOS,
		Region: "cn-beijing",
		Bucket: "metering-bucket",
		Prefix: "tiproxy/metering",
		TOS: &mconfig.MeteringTOSConfig{
			AssumeRoleARN:   "trn:iam::1234567890:role/metering",
			AccessKey:       "access-key",
			SecretAccessKey: "secret-access-key",
			SessionToken:    "session-token",
		},
	}, cfg.Metering)

	providerCfg := cfg.Metering.ToProviderConfig()
	require.Equal(t, storage.ProviderTypeTOS, providerCfg.Type)
	require.Equal(t, "cn-beijing", providerCfg.Region)
	require.Equal(t, "metering-bucket", providerCfg.Bucket)
	require.Equal(t, "tiproxy/metering", providerCfg.Prefix)
	require.Equal(t, &storage.TOSConfig{
		AssumeRoleARN:   "trn:iam::1234567890:role/metering",
		AccessKey:       "access-key",
		SecretAccessKey: "secret-access-key",
		SessionToken:    "session-token",
	}, providerCfg.TOS)
}

func TestProxyCheck(t *testing.T) {
	testcases := []struct {
		pre  func(*testing.T, *Config)
		post func(*testing.T, *Config)
		err  error
	}{
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.HighMemoryUsageRejectThreshold = -0.1
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.HighMemoryUsageRejectThreshold = 1.1
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.HighMemoryUsageRejectThreshold = 0.4
			},
			post: func(t *testing.T, c *Config) {
				require.Equal(t, 0.5, c.Proxy.HighMemoryUsageRejectThreshold)
			},
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Workdir = ""
			},
			post: func(t *testing.T, c *Config) {
				cwd, err := os.Getwd()
				require.NoError(t, err)
				require.Equal(t, filepath.Clean(filepath.Join(cwd, "work")), c.Workdir)
			},
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.ProxyProtocol = "v1"
			},
			err: ErrUnsupportedProxyProtocolVersion,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.ProxyProtocolNetworks = []string{"not-an-ip"}
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.ProxyProtocolNetworks = []string{"::ffff:192.0.2.123/32"}
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.ProxyProtocolNetworks = []string{"::ffff:192.0.2.123/96"}
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.ProxyProtocolNetworks = []string{"::192.0.2.123/32"}
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.ConnBufferSize = 100 * 1024 * 1024
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.PortRange = []int{10000}
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.PortRange = []int{10000, 9999}
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.Addr = "0.0.0.0:6000,0.0.0.0:6001"
				c.Proxy.PortRange = []int{10000, 10001}
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.BackendClusters = append(c.Proxy.BackendClusters, BackendCluster{})
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.BackendClusters = []BackendCluster{{Name: "c1", PDAddrs: ""}}
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.BackendClusters = []BackendCluster{{Name: "c1", PDAddrs: "127.0.0.1"}}
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.BackendClusters = []BackendCluster{
					{Name: "c1", PDAddrs: "127.0.0.1:2379"},
					{Name: "c1", PDAddrs: "127.0.0.1:2380"},
				}
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.BackendClusters = []BackendCluster{{Name: "c1", PDAddrs: "127.0.0.1:2379", NSServers: []string{"10.0.0.1:abc"}}}
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.FailBackendList = []string{"db-tidb-0", " "}
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Proxy.FailoverTimeout = -1
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.HA.GARPBurstCount = -1
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.HA.GARPRefreshCount = -1
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Security.ServerSQLTLS.RSAKeySize = MaxRSAKeySize + 1
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Security.ServerHTTPTLS.RSAKeySize = MaxRSAKeySize + 1
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Security.ClusterTLS.RSAKeySize = MaxRSAKeySize + 1
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Security.SQLTLS.RSAKeySize = -1
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Security.ServerSQLTLS.RSAKeySize = MaxRSAKeySize
			},
			post: func(*testing.T, *Config) {},
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Security.ServerSQLTLS.MinTLSVersion = "1.1"
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Security.ServerHTTPTLS.MinTLSVersion = "v1.0"
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Security.ClusterTLS.MinTLSVersion = "TLSv1.1"
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Security.SQLTLS.MinTLSVersion = "unknown"
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Security.ServerSQLTLS.MinTLSVersion = "TLSv"
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Security.ServerSQLTLS.MinTLSVersion = "1.3"
				c.Security.ServerHTTPTLS.MinTLSVersion = "v1.2"
				c.Security.ClusterTLS.MinTLSVersion = "TLSv1.3"
				c.Security.SQLTLS.MinTLSVersion = ""
			},
			post: func(*testing.T, *Config) {},
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Security.SQLTLS.AutoExpireDuration = "30d"
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Security.ServerSQLTLS.AutoExpireDuration = "0s"
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Security.ServerHTTPTLS.AutoExpireDuration = "-1h"
			},
			err: ErrInvalidConfigValue,
		},
		{
			pre: func(t *testing.T, c *Config) {
				c.Security.ClusterTLS.AutoExpireDuration = "24h"
			},
			post: func(*testing.T, *Config) {},
		},
	}
	for _, tc := range testcases {
		cfg := testProxyConfig
		tc.pre(t, &cfg)
		if tc.err != nil {
			require.ErrorIs(t, cfg.Check(), tc.err)
			continue
		}
		require.NoError(t, cfg.Check())
		tc.post(t, &cfg)
	}
}

func TestGetIPPort(t *testing.T) {
	for _, cas := range []struct {
		addr          string
		advertiseAddr string
		port          string
		nonUnicast    bool
	}{
		{":34", "", "34", true},
		{"0.0.0.0:34", "", "34", true},
		{"255.255.255.255:34", "", "34", true},
		{"239.255.255.255:34", "", "34", true},
		{"[FF02::1:FF47]:34", "", "34", true},
		{"127.0.0.1:34", "", "34", false},
		{"[F02::1:FF47]:34", "", "34", false},
		{"192.0.0.1:6049", "", "6049", false},
		{"0.0.0.0:1000", "tc-tiproxy-0.tc-tiproxy-peer.ns.svc", "1000", false},
	} {
		cfg := &Config{
			Proxy: ProxyServer{
				Addr:          cas.addr,
				AdvertiseAddr: cas.advertiseAddr,
			},
			API: API{
				Addr: cas.addr,
			},
		}
		ip, port, statusPort, err := cfg.GetIPPort()
		require.NoError(t, err)

		expectedIP := cas.advertiseAddr
		if len(expectedIP) == 0 {
			expectedIP, _, err = net.SplitHostPort(cas.addr)
			require.NoError(t, err)
			if cas.nonUnicast {
				expectedIP = sys.GetGlobalUnicastIP()
			}
		}
		require.Equal(t, expectedIP, ip)
		require.Equal(t, cas.port, port)
		require.Equal(t, cas.port, statusPort)
	}
}

func TestGetSQLAddrs(t *testing.T) {
	cfg := NewConfig()
	cfg.Proxy.Addr = "0.0.0.0:6000"
	cfg.Proxy.PortRange = nil
	addrs, err := cfg.Proxy.GetSQLAddrs()
	require.NoError(t, err)
	require.Equal(t, []string{"0.0.0.0:6000"}, addrs)

	cfg.Proxy.PortRange = []int{10000, 10002}
	addrs, err = cfg.Proxy.GetSQLAddrs()
	require.NoError(t, err)
	require.Equal(t, []string{"0.0.0.0:10000", "0.0.0.0:10001", "0.0.0.0:10002"}, addrs)
}

func TestParseNSServers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		input     []string
		expected  []string
		expectErr bool
	}{
		{
			name:     "ipv4 default port",
			input:    []string{"10.0.0.1"},
			expected: []string{"10.0.0.1:53"},
		},
		{
			name:     "hostname explicit port",
			input:    []string{"dns.example.com:5353"},
			expected: []string{"dns.example.com:5353"},
		},
		{
			name:     "ipv6 default port",
			input:    []string{"2001:db8::1"},
			expected: []string{"[2001:db8::1]:53"},
		},
		{
			name:      "bracketed ipv6 without port is invalid",
			input:     []string{"[2001:db8::1]"},
			expectErr: true,
		},
		{
			name:      "invalid port",
			input:     []string{"10.0.0.1:abc"},
			expectErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addrs, err := ParseNSServers(tc.input)
			if tc.expectErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expected, addrs)
		})
	}
}

func TestParseProxyProtocolNetworks(t *testing.T) {
	tests := []struct {
		name      string
		in        []string
		contained string
		also      string
		absent    string
		canonical string
		wantErr   bool
		errMsg    string
	}{
		{name: "empty"},
		{name: "cidr and ip", in: []string{"10.0.0.0/8", "192.168.1.10"}, contained: "10.1.2.3", absent: "11.0.0.1"},
		{name: "ipv6", in: []string{"2001:db8::1"}, contained: "2001:db8::1", absent: "2001:db8::2"},
		{name: "ipv6 slash 32", in: []string{"::/32"}, contained: "::1", absent: "192.0.2.123"},
		{name: "ipv4 mapped", in: []string{"::ffff:192.0.2.123"}, contained: "192.0.2.123", also: "::ffff:192.0.2.123", absent: "::1", canonical: "192.0.2.123/32"},
		{name: "ipv4 mapped cidr", in: []string{"::ffff:10.0.0.0/104"}, contained: "10.1.2.3", also: "::ffff:10.1.2.3", absent: "::1", canonical: "10.0.0.0/8"},
		{name: "ipv4 mapped host cidr", in: []string{"::ffff:192.0.2.123/128"}, contained: "192.0.2.123", also: "::ffff:192.0.2.123", absent: "::1", canonical: "192.0.2.123/32"},
		{name: "ipv4 mapped prefix 97", in: []string{"::ffff:192.0.2.123/97"}, contained: "192.0.2.123", absent: "8.8.8.8", canonical: "128.0.0.0/1"},
		{name: "bad", in: []string{"nope"}, wantErr: true},
		{name: "empty item", in: []string{"10.0.0.0/8", " "}, wantErr: true},
		{name: "ipv4 mapped short prefix", in: []string{"::ffff:192.0.2.123/32"}, wantErr: true, errMsg: "between 97 and 128"},
		{name: "ipv4 mapped prefix 95", in: []string{"::ffff:192.0.2.123/95"}, wantErr: true, errMsg: "between 97 and 128"},
		{name: "ipv4 mapped hex prefix", in: []string{"::ffff:c000:27b/32"}, wantErr: true, errMsg: "between 97 and 128"},
		{name: "ipv4 mapped prefix 96", in: []string{"::ffff:192.0.2.123/96"}, wantErr: true, errMsg: "0.0.0.0/0"},
		{name: "ipv4 mapped hex prefix 96", in: []string{"::ffff:c000:27b/96"}, wantErr: true, errMsg: "0.0.0.0/0"},
		{name: "ipv4 compatible prefix 32", in: []string{"::192.0.2.123/32"}, wantErr: true, errMsg: "between 97 and 128"},
		{name: "ipv4 compatible prefix 96", in: []string{"::192.0.2.123/96"}, wantErr: true, errMsg: "between 97 and 128"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ps := &ProxyServer{ProxyServerOnline: ProxyServerOnline{ProxyProtocolNetworks: test.in}}
			nets, err := ps.ParseProxyProtocolNetworks()
			if test.wantErr {
				require.ErrorIs(t, err, ErrInvalidConfigValue)
				if test.errMsg != "" {
					require.ErrorContains(t, err, test.errMsg)
				}
				return
			}
			require.NoError(t, err)
			if test.contained == "" {
				require.Nil(t, nets)
				return
			}
			require.True(t, cidrListContains(nets, test.contained))
			require.False(t, cidrListContains(nets, test.absent))
			if test.also != "" {
				require.True(t, cidrListContains(nets, test.also))
			}
			if test.canonical != "" {
				require.Equal(t, test.canonical, nets[0].String())
			}
		})
	}
}

func cidrListContains(nets []*net.IPNet, ip string) bool {
	parsed := net.ParseIP(ip)
	for _, n := range nets {
		if n.Contains(parsed) {
			return true
		}
	}
	return false
}

func TestCloneConfig(t *testing.T) {
	cfg := testProxyConfig
	cfg.Labels = map[string]string{"a": "b"}
	cfg.Proxy.PublicEndpoints = []string{"1.1.1.0/24"}
	cfg.Proxy.ProxyProtocolNetworks = []string{"10.0.0.0/8"}
	clone := cfg.Clone()
	require.Equal(t, cfg, *clone)
	cfg.Labels["c"] = "d"
	cfg.Proxy.PublicEndpoints[0] = "2.2.2.0/24"
	cfg.Proxy.ProxyProtocolNetworks[0] = "11.0.0.0/8"
	cfg.Proxy.FailBackendList[0] = "db-tidb-9"
	cfg.Proxy.BackendClusters[0].Name = "cluster-updated"
	cfg.Proxy.BackendClusters[0].NSServers[0] = "10.0.0.9"
	require.NotContains(t, clone.Labels, "c")
	require.Equal(t, []string{"1.1.1.0/24"}, clone.Proxy.PublicEndpoints)
	require.Equal(t, []string{"10.0.0.0/8"}, clone.Proxy.ProxyProtocolNetworks)
	require.Equal(t, []string{"db-tidb-0", "db-tidb-1"}, clone.Proxy.FailBackendList)
	require.Equal(t, "cluster-a", clone.Proxy.BackendClusters[0].Name)
	require.Equal(t, []string{"10.0.0.2", "10.0.0.3"}, clone.Proxy.BackendClusters[0].NSServers)
}

func TestGetBackendClusters(t *testing.T) {
	cfg := NewConfig()
	cfg.Proxy.PDAddrs = "127.0.0.1:2379,127.0.0.2:2379"
	cfg.Proxy.BackendClusters = nil

	clusters := cfg.GetBackendClusters()
	require.Len(t, clusters, 1)
	require.Equal(t, DefaultBackendClusterName, clusters[0].Name)
	require.Equal(t, cfg.Proxy.PDAddrs, clusters[0].PDAddrs)

	cfg.Proxy.BackendClusters = []BackendCluster{
		{Name: "cluster-a", PDAddrs: "127.0.0.3:2379"},
	}
	clusters = cfg.GetBackendClusters()
	require.Len(t, clusters, 1)
	require.Equal(t, "cluster-a", clusters[0].Name)
	require.Equal(t, "127.0.0.3:2379", clusters[0].PDAddrs)

	cfg.Proxy.BackendClusters = nil
	cfg.Proxy.PDAddrs = ""
	require.Nil(t, cfg.GetBackendClusters())
}
