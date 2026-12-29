// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"bufio"
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDoRequestDoesNotDowngradeHTTPS(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, ln.Close()) })

	var httpHits atomic.Int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveMaybeTLS(conn, &httpHits)
		}
	}()

	host, portStr, err := net.SplitHostPort(ln.Addr().String())
	require.NoError(t, err)
	port, err := strconv.Atoi(portStr)
	require.NoError(t, err)

	client := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // G402: test forces a TLS handshake against a local listener
		},
	}
	_, err = doRequest(context.Background(), &Context{
		Client: client,
		Host:   host,
		Port:   port,
		SSL:    true,
	}, http.MethodPost, "/api/traffic/replay", strings.NewReader("password=secret"))
	require.Error(t, err)
	require.Equal(t, int32(0), httpHits.Load())
}

func serveMaybeTLS(conn net.Conn, httpHits *atomic.Int32) {
	defer conn.Close()
	reader := bufio.NewReader(conn)
	first, err := reader.Peek(1)
	if err != nil {
		return
	}
	if first[0] == 0x16 {
		// Close during the TLS handshake so a downgrading client would retry HTTP.
		return
	}
	req, err := http.ReadRequest(reader)
	if err != nil {
		return
	}
	httpHits.Add(1)
	_, _ = io.Copy(io.Discard, req.Body)
	_ = req.Body.Close()
	_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"))
}

func TestReplayPasswordRedirect(t *testing.T) {
	path := filepath.Join(t.TempDir(), "password")
	require.NoError(t, os.WriteFile(path, []byte("from-file\n"), 0o600))
	var forwarded atomic.Bool
	plain := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		forwarded.Store(true)
	}))
	t.Cleanup(plain.Close)

	var received atomic.Bool
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received.Store(r.PostFormValue("password") == "from-file")
		http.Redirect(w, r, plain.URL, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(srv.Close)
	host, port := hostPort(t, srv.URL)
	cmd := GetRootCmd(srv.Client().Transport.(*http.Transport).TLSClientConfig)
	cmd.SetArgs([]string{"--host", host, "--port", strconv.Itoa(port), "traffic", "replay", "--username", "u1", "--password-file", path})
	cmd.SetErr(io.Discard)
	cmd.SetOut(io.Discard)
	err := cmd.Execute()
	require.True(t, received.Load())
	require.False(t, forwarded.Load())
	require.Error(t, err)
}

func TestDoRequestHTTP(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, "ok=1", string(body))
		_, err = w.Write([]byte("done"))
		require.NoError(t, err)
	}))
	t.Cleanup(srv.Close)

	host, port := hostPort(t, srv.URL)
	got, err := doRequest(context.Background(), &Context{
		Client: srv.Client(),
		Host:   host,
		Port:   port,
	}, http.MethodPost, "/api/traffic/show", strings.NewReader("ok=1"))
	require.NoError(t, err)
	require.Equal(t, "done", got)
}

func hostPort(t *testing.T, rawURL string) (string, int) {
	t.Helper()
	u, err := url.Parse(rawURL)
	require.NoError(t, err)
	host, portStr, err := net.SplitHostPort(u.Host)
	require.NoError(t, err)
	port, err := strconv.Atoi(portStr)
	require.NoError(t, err)
	return host, port
}
