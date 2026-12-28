// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package http

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/pingcap/tiproxy/lib/util/errors"
	pnet "github.com/pingcap/tiproxy/pkg/proxy/net"
)

type Client struct {
	cli          *http.Client
	getTLSConfig func() *tls.Config
}

func NewHTTPClient(getTLSConfig func() *tls.Config) *Client {
	return NewHTTPClientWithDialContext(getTLSConfig, nil)
}

func NewHTTPClientWithDialContext(getTLSConfig func() *tls.Config, dialContext func(ctx context.Context, network, addr string) (net.Conn, error)) *Client {
	// Since TLS config will hot reload, `TLSClientConfig` need update by `getTLSConfig()`
	// to obtain the latest TLS config.
	return &Client{
		cli: &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: getTLSConfig(),
				DialContext:     dialContext,
				// When all the TiProxy/backend instances restart at once, the DNS entries may not be updated immediately.
				// TiProxy may keep using the wrong connection to any owner or backend, so we disable keep-alive to avoid this issue.
				DisableKeepAlives: true,
			},
		},
		getTLSConfig: getTLSConfig,
	}
}

func (client *Client) Get(addr, path string, b backoff.BackOff, timeout time.Duration) ([]byte, error) {
	// http cli is shared in the server, copy cli is to avoid concurrently setting http request timeout
	cli := *client.cli
	cli.Timeout = timeout
	// Reload publishes a new tls.Config. Use it for this request so a rotated
	// CA and server-name check use the current trust roots.
	if base, ok := cli.Transport.(*http.Transport); ok {
		tr := base.Clone()
		tr.TLSClientConfig = client.getTLSConfig()
		cli.Transport = tr
	}
	schema := "http"
	// If the `http.Client.Transport.TLSClientConfig` is nil, it will be set to not nil when first time
	// calling `http.Client.Get()`. So the url schema decided by `client.getTLSConfig()`, which indicate
	// TiProxy server contain TLS config or not.
	// See https://github.com/pingcap/tiproxy/issues/602
	if tlsConfig := client.getTLSConfig(); tlsConfig != nil {
		schema = "https"
	}
	url := fmt.Sprintf("%s://%s%s", schema, addr, path)
	var body []byte
	err := ConnectWithRetry(func() error {
		resp, err := cli.Get(url)
		if err != nil {
			return err
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			return backoff.Permanent(errors.Errorf("http status %d", resp.StatusCode))
		}
		body, err = io.ReadAll(resp.Body)
		if err != nil {
			return errors.Errorf("read response body failed, url: %s, err: %s", url, err.Error())
		}
		return err
	}, b)
	return body, err
}

func ConnectWithRetry(connect func() error, b backoff.BackOff) error {
	err := backoff.Retry(func() error {
		err := connect()
		if !pnet.IsRetryableError(err) {
			return backoff.Permanent(err)
		}
		return err
	}, b)
	return err
}
