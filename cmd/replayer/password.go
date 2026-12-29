// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"os"

	"github.com/pingcap/tiproxy/lib/util/errors"
	"github.com/pingcap/tiproxy/lib/util/security"
	"github.com/spf13/cobra"
)

// replayPasswordEnv is the environment variable that supplies the replay password
// when neither --password-file nor --password is set.
const replayPasswordEnv = "TIPROXY_REPLAY_PASSWORD" //nolint:gosec // G101: environment variable name, not a credential

func resolveReplayPassword(cmd *cobra.Command, password, passwordFile string) (string, error) {
	passwordSet := cmd.Flags().Changed("password")
	fileSet := cmd.Flags().Changed("password-file")
	if passwordSet && fileSet {
		return "", errors.New("use only one of --password and --password-file")
	}
	if fileSet {
		return security.ReadOwnerOnlyString(passwordFile)
	}
	if passwordSet {
		fmt.Fprintln(cmd.ErrOrStderr(), "warning: --password is visible to other local processes; prefer --password-file or TIPROXY_REPLAY_PASSWORD")
		return password, nil
	}
	if env := os.Getenv(replayPasswordEnv); env != "" {
		return env, nil
	}
	return password, nil
}
