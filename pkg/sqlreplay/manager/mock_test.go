// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package manager

import (
	"crypto/tls"
	"time"

	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/pkg/proxy/backend"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/capture"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/replay"
)

type fixedConfigGetter struct {
	cfg *config.Config
}

func (g *fixedConfigGetter) GetConfig() *config.Config {
	return g.cfg
}

func fixedConfig(cfg *config.Config) config.ConfigGetter {
	return &fixedConfigGetter{cfg: cfg}
}

var _ CertManager = (*mockCertMgr)(nil)

type mockCertMgr struct {
}

func (mockCertMgr) SQLTLS() *tls.Config {
	return nil
}

var _ capture.Capture = (*mockCapture)(nil)

type mockCapture struct {
	progress float64
	err      error
}

func (m *mockCapture) InitConn(startTime time.Time, connID uint64, db string) {
}

func (m *mockCapture) Capture(packet []byte, startTime time.Time, connID uint64, initSession func() (string, error)) {
}

func (m *mockCapture) Close() {
}

func (m *mockCapture) Progress() (float64, time.Time, bool, error) {
	return m.progress, time.Time{}, false, m.err
}

func (m *mockCapture) Stop(err error) {
	m.err = err
}

func (m *mockCapture) Start(capture.CaptureConfig) error {
	m.progress = 0
	m.err = nil
	return nil
}

var _ replay.Replay = (*mockReplay)(nil)

type mockReplay struct {
	progress float64
	err      error
<<<<<<< HEAD
=======
	done     bool
	cfg      replay.ReplayConfig
>>>>>>> b109b125 (*: Support security.redact-info-log to redact logs (#1438))
}

func (m *mockReplay) Close() {
}

func (m *mockReplay) Progress() (float64, time.Time, bool, error) {
	return m.progress, time.Time{}, false, m.err
}

func (m *mockReplay) Start(cfg replay.ReplayConfig, backendTLSConfig *tls.Config, hsHandler backend.HandshakeHandler, bcConfig *backend.BCConfig) error {
	m.cfg = cfg
	m.progress = 0
	m.err = nil
	return nil
}

func (m *mockReplay) Stop(err error) {
	m.err = err
}
