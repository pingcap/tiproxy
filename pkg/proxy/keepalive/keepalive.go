// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package keepalive

import (
	"net"
	"time"

	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/errors"
)

var (
	ErrKeepAlive = errors.New("failed to set keepalive and timeout")
)

func SetKeepalive(conn net.Conn, cfg config.KeepAlive) error {
	tcpcn, ok := conn.(*net.TCPConn)
	if !ok {
		return errors.Wrapf(ErrKeepAlive, "not net.TCPConn")
	}

	if err := tcpcn.SetKeepAlive(cfg.Enabled); err != nil {
		return errors.Wrap(err, ErrKeepAlive)
	}

	syscn, err := tcpcn.SyscallConn()
	if err != nil {
		return errors.Wrap(err, ErrKeepAlive)
	}

	var kerr, terr error
	return errors.Collect(ErrKeepAlive, kerr, terr, syscn.Control(func(fd uintptr) {
		if cfg.Enabled {
			kerr = setKeepalive(fd, cfg)
		}
		terr = setTimeout(fd, cfg)
	}))
}

// linuxUserTimeout is the TCP_USER_TIMEOUT value. See config.KeepAlive.Timeout.
// A timeout below Idle+Cnt*Intvl is raised. Zero stays unset.
func linuxUserTimeout(cfg config.KeepAlive) time.Duration {
	timeout := cfg.Timeout
	if !cfg.Enabled || timeout <= 0 || cfg.Idle <= 0 || cfg.Cnt <= 0 || cfg.Intvl <= 0 {
		return timeout
	}
	budget := cfg.Idle + time.Duration(cfg.Cnt)*cfg.Intvl
	if timeout < budget {
		return budget
	}
	return timeout
}
