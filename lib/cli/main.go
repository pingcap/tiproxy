// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"crypto/tls"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/pingcap/tiproxy/lib/config"
	lg "github.com/pingcap/tiproxy/lib/util/logger"
	"github.com/pingcap/tiproxy/lib/util/security"
	"github.com/spf13/cobra"
)

func GetRootCmd(tlsConfig *tls.Config) *cobra.Command {
	rootCmd := &cobra.Command{
		Use:          "tiproxyctl",
		Short:        "cli",
		SilenceUsage: true,
	}
	rootCmd.SetOut(os.Stdout)
	rootCmd.SetErr(os.Stderr)

	ctx := &Context{}

	host := rootCmd.PersistentFlags().String("host", "localhost", "API gateway host")
	port := rootCmd.PersistentFlags().Int("port", 3080, "API gateway port")
	logEncoder := rootCmd.PersistentFlags().String("log_encoder", "tidb", "log in format of tidb, console, or json")
	logLevel := rootCmd.PersistentFlags().String("log_level", "warn", "log level")
	insecure := rootCmd.PersistentFlags().BoolP("insecure", "k", false, "enable TLS without CA, useful for testing, or for expired certs")
	caPath := rootCmd.PersistentFlags().String("ca", "", "CA to verify server certificates, set to 'skip' if want to enable SSL without verification")
	certPath := rootCmd.PersistentFlags().String("cert", "", "cert for server-side client authentication")
	keyPath := rootCmd.PersistentFlags().String("key", "", "key for server-side client authentication")
	allowPlaintext := rootCmd.PersistentFlags().Bool("allow-plaintext", false, "allow sending the replay password over HTTP; traffic replay otherwise requires TLS")
	rootCmd.PersistentFlags().Bool("indent", true, "whether indent the returned json")
	rootCmd.PersistentPreRunE = func(_ *cobra.Command, _ []string) error {
		logger, _, _, err := lg.BuildLogger(&config.Log{
			Encoder: *logEncoder,
			LogOnline: config.LogOnline{
				Level: *logLevel,
			},
		})
		if err != nil {
			return err
		}
		if tlsConfig == nil {
			skipCA := *insecure
			realCAPath := *caPath
			if skipCA {
				realCAPath = ""
			}
			tlsConfig, err = security.BuildClientTLSConfig(logger, config.TLSConfig{
				CA:     realCAPath,
				Cert:   *certPath,
				Key:    *keyPath,
				SkipCA: skipCA,
			})
			if err != nil {
				return err
			}
		}
		ctx.Logger = logger.Named("cli")
		ctx.Client = &http.Client{
			Transport: &http.Transport{
				Proxy:           http.ProxyFromEnvironment,
				TLSClientConfig: tlsConfig,
				DialContext: (&net.Dialer{
					Timeout:   30 * time.Second,
					KeepAlive: 30 * time.Second,
				}).DialContext,
				MaxIdleConns:          100,
				IdleConnTimeout:       30 * time.Second,
				TLSHandshakeTimeout:   10 * time.Second,
				ExpectContinueTimeout: 1 * time.Second,
			},
			// Do not follow redirects. A 307/308 would resend the replay password,
			// including to a plaintext HTTP target.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
		ctx.Host = *host
		ctx.Port = *port
		ctx.SSL = tlsConfig != nil
		ctx.AllowPlaintext = *allowPlaintext
		return nil
	}

	rootCmd.AddCommand(GetNamespaceCmd(ctx))
	rootCmd.AddCommand(GetConfigCmd(ctx))
	rootCmd.AddCommand(GetHealthCmd(ctx))
	rootCmd.AddCommand(GetTrafficCmd(ctx))
	return rootCmd
}
