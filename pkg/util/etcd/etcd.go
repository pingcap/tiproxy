// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package etcd

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/url"
	"time"

	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/errors"
	"github.com/pingcap/tiproxy/lib/util/retry"
	"github.com/pingcap/tiproxy/pkg/manager/cert"
	"github.com/pingcap/tiproxy/pkg/util/netutil"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/client/pkg/v3/transport"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/keepalive"
)

// InitEtcdClient initializes an etcd client that connects to PD ETCD server.
func InitEtcdClient(logger *zap.Logger, cfg *config.Config, certMgr *cert.CertManager) (*clientv3.Client, error) {
	pdAddr := cfg.Proxy.PDAddrs
	if len(pdAddr) == 0 {
		// use tidb server addresses directly
		return nil, nil
	}
	return InitEtcdClientWithTLSGetter(logger, pdAddr, certMgr.ClusterTLS, nil)
}

// InitEtcdClientWithAddrs initializes an etcd client that connects to PD ETCD servers.
func InitEtcdClientWithAddrs(logger *zap.Logger, pdAddrs string, tlsConfig *tls.Config) (*clientv3.Client, error) {
	return InitEtcdClientWithAddrsAndDialer(logger, pdAddrs, tlsConfig, nil)
}

func InitEtcdClientWithAddrsAndDialer(logger *zap.Logger, pdAddrs string, tlsConfig *tls.Config,
	dnsDialer *netutil.DNSDialer) (*clientv3.Client, error) {
	var getTLSConfig func() *tls.Config
	if tlsConfig != nil {
		cfg := tlsConfig
		getTLSConfig = func() *tls.Config { return cfg }
	}
	return InitEtcdClientWithTLSGetter(logger, pdAddrs, getTLSConfig, dnsDialer)
}

// InitEtcdClientWithTLSGetter initializes an etcd client that reads the latest
// cluster TLS config on every handshake, so CA reload does not mutate a live tls.Config.
func InitEtcdClientWithTLSGetter(logger *zap.Logger, pdAddrs string, getTLSConfig func() *tls.Config,
	dnsDialer *netutil.DNSDialer) (*clientv3.Client, error) {
	pdEndpoints := config.SplitAddrList(pdAddrs)
	logger.Info("connect ETCD servers", zap.Strings("addrs", pdEndpoints))
	dialOptions := []grpc.DialOption{
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:    10 * time.Second,
			Timeout: 3 * time.Second,
		}),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{
				BaseDelay:  time.Second,
				Multiplier: 1.1,
				Jitter:     0.1,
				MaxDelay:   3 * time.Second,
			},
			MinConnectTimeout: 3 * time.Second,
		}),
	}
	if dnsDialer != nil {
		dialOptions = append(dialOptions, grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			return dnsDialer.DialContext(ctx, "tcp", addr)
		}))
	}
	var tlsConfig *tls.Config
	if getTLSConfig != nil {
		tlsConfig = getTLSConfig()
	}
	if tlsConfig != nil {
		// etcd builds credentials from cfg.TLS, then DialOptions override them.
		// The override fetches the latest config on reconnect after CA rotation.
		dialOptions = append(dialOptions, grpc.WithTransportCredentials(newReloadingTLSCredentials(getTLSConfig)))
	}
	etcdClient, err := clientv3.New(clientv3.Config{
		Endpoints:        pdEndpoints,
		TLS:              tlsConfig,
		Logger:           logger.Named("etcdcli"),
		AutoSyncInterval: 30 * time.Second,
		DialTimeout:      5 * time.Second,
		DialOptions:      dialOptions,
	})
	if err != nil {
		return nil, errors.Wrapf(err, "init etcd client failed")
	}
	if err := syncEtcdClient(context.Background(), etcdClient); err != nil {
		logger.Warn("sync ETCD member endpoints after init failed", zap.Error(err))
	}
	return etcdClient, nil
}

func GetKVs(ctx context.Context, etcdCli *clientv3.Client, key string, opts []clientv3.OpOption, timeout, retryIntvl time.Duration, retryCnt uint64) ([]*mvccpb.KeyValue, error) {
	var resp *clientv3.GetResponse
	err := retry.Retry(func() error {
		childCtx, cancel := context.WithTimeout(ctx, timeout)
		var err error
		resp, err = etcdCli.Get(childCtx, key, opts...)
		cancel()
		return errors.WithStack(err)
	}, ctx, retryIntvl, retryCnt)
	if err != nil {
		return nil, err
	}
	return resp.Kvs, nil
}

// CreateEtcdServer creates an etcd server and is only used for testing.
func CreateEtcdServer(addr, dir string, lg *zap.Logger) (*embed.Etcd, error) {
	clientListenAddr, clientAdvertiseAddr, err := allocEtcdServerAddr(addr)
	if err != nil {
		return nil, err
	}
	clientURL, err := url.Parse(fmt.Sprintf("http://%s", clientListenAddr))
	if err != nil {
		return nil, err
	}
	clientAdvertiseURL, err := url.Parse(fmt.Sprintf("http://%s", clientAdvertiseAddr))
	if err != nil {
		return nil, err
	}
	host, _, err := net.SplitHostPort(clientAdvertiseAddr)
	if err != nil {
		return nil, err
	}
	var peerListenAddr, peerAdvertiseAddr string
	for peerListenAddr == "" || peerListenAddr == clientListenAddr {
		peerListenAddr, peerAdvertiseAddr, err = allocEtcdServerAddr(net.JoinHostPort(host, "0"))
		if err != nil {
			return nil, err
		}
	}
	peerURL, err := url.Parse(fmt.Sprintf("http://%s", peerListenAddr))
	if err != nil {
		return nil, err
	}
	peerAdvertiseURL, err := url.Parse(fmt.Sprintf("http://%s", peerAdvertiseAddr))
	if err != nil {
		return nil, err
	}
	cfg := embed.NewConfig()
	cfg.Dir = dir
	// Keep peer and client traffic on separate ports. Sharing the port with
	// SO_REUSEPORT can send a client connection to the peer listener, where the
	// gRPC client receives an HTTP/1.1 response.
	cfg.ListenClientUrls = []url.URL{*clientURL}
	cfg.ListenPeerUrls = []url.URL{*peerURL}
	cfg.AdvertiseClientUrls = []url.URL{*clientAdvertiseURL}
	cfg.AdvertisePeerUrls = []url.URL{*peerAdvertiseURL}
	cfg.InitialCluster = fmt.Sprintf("%s=%s", cfg.Name, peerAdvertiseURL.String())
	cfg.ZapLoggerBuilder = embed.NewZapLoggerBuilder(lg)
	cfg.LogLevel = "fatal"
	// Reuse port so that it can reboot with the same port immediately.
	cfg.SocketOpts = transport.SocketOpts{
		ReuseAddress: true,
		ReusePort:    true,
	}
	etcd, err := embed.StartEtcd(cfg)
	if err != nil {
		return nil, err
	}
	<-etcd.Server.ReadyNotify()
	return etcd, err
}

func allocEtcdServerAddr(addr string) (listenAddr, advertiseAddr string, err error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", "", err
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	if port != "0" {
		return net.JoinHostPort(host, port), net.JoinHostPort(host, port), nil
	}
	ln, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
	if err != nil {
		return "", "", err
	}
	defer func() {
		closeErr := ln.Close()
		if err == nil && closeErr != nil {
			err = closeErr
		}
	}()
	return ln.Addr().String(), ln.Addr().String(), nil
}

func ConfigForEtcdTest(endpoint string) *config.Config {
	return &config.Config{
		Proxy: config.ProxyServer{
			Addr:    "0.0.0.0:6000",
			PDAddrs: endpoint,
		},
		API: config.API{
			Addr: "0.0.0.0:3080",
		},
	}
}

type etcdSyncer interface {
	Sync(ctx context.Context) error
}

func syncEtcdClient(ctx context.Context, cli etcdSyncer) error {
	syncCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return errors.WithStack(cli.Sync(syncCtx))
}
