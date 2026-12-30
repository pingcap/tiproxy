// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"os"
	"strings"

	"github.com/pingcap/tiproxy/lib/util/errors"
	"github.com/pingcap/tiproxy/lib/util/security"
	"github.com/spf13/cobra"
)

const redactedPasswordArg = "xxxxx"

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

// redactPasswordFromArgs replaces --password values in args so /debug/pprof/cmdline
// cannot echo the replay password. The kernel command line is unchanged.
func redactPasswordFromArgs(args []string) {
	// Scan backwards so masking a value cannot hide a password flag we still need to inspect.
	for i := len(args) - 1; i >= 0; i-- {
		arg := args[i]
		switch {
		case arg == "--password" || arg == "-password":
			if i+1 < len(args) {
				args[i+1] = redactedPasswordArg
			}
		case strings.HasPrefix(arg, "--password="):
			args[i] = "--password=" + redactedPasswordArg
		case strings.HasPrefix(arg, "-password="):
			args[i] = "-password=" + redactedPasswordArg
		}
	}
}
