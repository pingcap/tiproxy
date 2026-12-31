// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	grpc_zap "github.com/grpc-ecosystem/go-grpc-middleware/logging/zap"
	grpc_ctxtags "github.com/grpc-ecosystem/go-grpc-middleware/tags"
	"github.com/pingcap/kvproto/pkg/diagnosticspb"
	"github.com/pingcap/sysutil"
	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/errors"
	mgrcrt "github.com/pingcap/tiproxy/pkg/manager/cert"
	mgrns "github.com/pingcap/tiproxy/pkg/manager/namespace"
	"github.com/pingcap/tiproxy/pkg/proxy/proxyprotocol"
	mgrrp "github.com/pingcap/tiproxy/pkg/sqlreplay/manager"
	"github.com/pingcap/tiproxy/pkg/util/waitgroup"
	"github.com/soheilhy/cmux"
	"go.uber.org/atomic"
	"go.uber.org/ratelimit"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
)

const (
	// DefAPILimit is the global API limit per second.
	DefAPILimit = 100
	// DefConnTimeout is used as timeout duration in the HTTP server.
	DefConnTimeout = 30 * time.Second
)

type HTTPHandler interface {
	RegisterHTTP(c *gin.Engine) error
}

// healthChecker reports whether the instance is serving. It is satisfied by
// *health.Manager; defined here so the api package does not depend on the health
// package.
type healthChecker interface {
	Healthy() (bool, string)
}

type ConfigManager interface {
	GetConfig() *config.Config
	SetTOMLConfig(data []byte) error
	GetConfigChecksum() uint32
	GetNamespace(ctx context.Context, ns string) (*config.Namespace, error)
	ListAllNamespace(ctx context.Context) ([]*config.Namespace, error)
	SetNamespace(ctx context.Context, ns string, nsc *config.Namespace) error
	DelNamespace(ctx context.Context, ns string) error
}

type Managers struct {
	CfgMgr        ConfigManager
	NsMgr         mgrns.NamespaceManager
	CertMgr       *mgrcrt.CertManager
	BackendReader BackendReader
	ReplayJobMgr  mgrrp.JobManager
	Health        healthChecker
}

type Server struct {
	listener net.Listener
	wg       waitgroup.WaitGroup
	limit    ratelimit.Limiter
	ready    *atomic.Bool
	lg       *zap.Logger
	grpc     *grpc.Server
	// manualHealthOverride is nil unless the debug API forces the health endpoint response.
	manualHealthOverride atomic.Pointer[manualHealthOverride]
	mgr                  Managers
}

func NewServer(cfg config.API, lg *zap.Logger, mgr Managers, handler HTTPHandler, ready *atomic.Bool) (*Server, error) {
	if err := cfg.Check(); err != nil {
		return nil, err
	}

	grpcOpts := []grpc_zap.Option{
		grpc_zap.WithLevels(func(code codes.Code) zapcore.Level {
			return zap.InfoLevel
		}),
	}
	h := &Server{
		limit: ratelimit.New(DefAPILimit),
		ready: ready,
		lg:    lg,
		grpc: grpc.NewServer(
			grpc.ChainUnaryInterceptor(
				grpc_ctxtags.UnaryServerInterceptor(grpc_ctxtags.WithFieldExtractor(grpc_ctxtags.CodeGenRequestFieldExtractor)),
				grpc_zap.UnaryServerInterceptor(lg.Named("grpcu"), grpcOpts...),
			),
			grpc.ChainStreamInterceptor(
				grpc_ctxtags.StreamServerInterceptor(grpc_ctxtags.WithFieldExtractor(grpc_ctxtags.CodeGenRequestFieldExtractor)),
				grpc_zap.StreamServerInterceptor(lg.Named("grpcs"), grpcOpts...),
			),
		),
		mgr: mgr,
	}

	var err error
	h.listener, err = net.Listen("tcp", cfg.Addr)
	if err != nil {
		return nil, err
	}
	switch cfg.ProxyProtocol {
	case "v2":
		h.listener = proxyprotocol.NewListener(h.listener)
	}

	gin.SetMode(gin.ReleaseMode)
	engine := gin.New()
	engine.UseH2C = true
	engine.Use(
		gin.Recovery(),
		h.rateLimit,
		h.readyState,
		h.grpcServer,
		h.attachLogger,
	)

	h.registerGrpc(mgr.CfgMgr)
	h.registerAPI(engine.Group("/api"))
	// The paths are consistent with other components.
	h.registerMetrics(engine.Group("metrics"))
	h.registerDebug(engine.Group("debug"))

	if handler != nil {
		if err := handler.RegisterHTTP(engine); err != nil {
			return nil, errors.WithStack(err)
		}
	}

	if tlscfg := mgr.CertMgr.ServerHTTPTLS(); tlscfg != nil {
		if tlscfg.ClientAuth == tls.NoClientCert {
			lg.Warn("admin API TLS listener does not authenticate clients")
		}
		mux := cmux.New(h.listener)
		mux.SetReadTimeout(DefConnTimeout)
		plainHealthListener := mux.Match(cmux.HTTP1Fast())
		tlsListener := tls.NewListener(mux.Match(cmux.TLS()), tlscfg)

		h.serveHTTP("HTTP health", plainHealthListener, h.newHTTPHealthHandler())
		h.serveHTTP("HTTPS", tlsListener, engine.Handler())
		h.wg.RunWithRecover(func() {
			lg.Info("HTTP mux closed", zap.Error(mux.Serve()))
		}, nil, h.lg)
		return h, nil
	}

	h.serveHTTP("HTTP", h.listener, engine.Handler())
	return h, nil
}

func (h *Server) serveHTTP(name string, listener net.Listener, handler http.Handler) {
	hsrv := http.Server{
		Handler:           handler,
		ReadHeaderTimeout: DefConnTimeout,
		IdleTimeout:       DefConnTimeout,
	}

	h.wg.RunWithRecover(func() {
		h.lg.Info(name+" closed", zap.Error(hsrv.Serve(listener)))
	}, nil, h.lg)
}

func (h *Server) newHTTPHealthHandler() http.Handler {
	engine := gin.New()
	engine.Use(
		gin.Recovery(),
		h.rateLimit,
		h.readyState,
		h.attachLogger,
	)
	// Keep the plaintext health routes consistent with the main server.
	engine.GET("/api/debug/health", h.DebugHealth)
	engine.GET("/debug/health", h.DebugHealth)
	return engine.Handler()
}

func (h *Server) rateLimit(c *gin.Context) {
	_ = h.limit.Take()
}

func (h *Server) attachLogger(c *gin.Context) {
	start := time.Now()
	c.Next()
	latency := time.Since(start)
	status := c.Writer.Status()

	fields := make([]zapcore.Field, 0, 7)
	fields = append(fields,
		zap.Int("status", status),
		zap.String("method", c.Request.Method),
		// RemoteAddr comes from the accepted connection (or the configured Proxy
		// Protocol listener), so HTTP forwarding headers cannot spoof this field.
		zap.String("remote-addr", c.Request.RemoteAddr),
		zap.String("user-agent", c.Request.UserAgent()),
		zap.Duration("latency", latency),
	)

	path := c.Request.URL.Path
	switch {
	case len(c.Errors) > 0 || (status >= http.StatusBadRequest && status < 600):
		errs := make([]error, 0, len(c.Errors))
		for _, e := range c.Errors {
			errs = append(errs, e)
		}
		fields = append(fields, zap.Errors("errs", errs))
		h.lg.Warn(path, fields...)
	case isSensitiveOperation(c.Request.Method):
		// Keep mutating API calls visible at the default log level without
		// recording request bodies, which may contain credentials or secrets.
		h.lg.Info(path, fields...)
	}
}

func isSensitiveOperation(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return false
	default:
		return true
	}
}

func (h *Server) readyState(c *gin.Context) {
	if !h.ready.Load() {
		c.Abort()
		c.JSON(http.StatusInternalServerError, "service not ready")
	}
}

func (h *Server) registerGrpc(cfgmgr ConfigManager) {
	diagnosticspb.RegisterDiagnosticsServer(h.grpc, sysutil.NewDiagnosticsServer(cfgmgr.GetConfig().Log.LogFile.Filename))
}

func (h *Server) grpcServer(ctx *gin.Context) {
	if ctx.Request.ProtoMajor == 2 && strings.HasPrefix(ctx.GetHeader("Content-Type"), "application/grpc") {
		ctx.Status(http.StatusOK)
		h.grpc.ServeHTTP(ctx.Writer, ctx.Request)
		ctx.Abort()
	} else {
		ctx.Next()
	}
}

func (h *Server) registerAPI(g *gin.RouterGroup) {
	{
		adminGroup := g.Group("admin")
		h.registerNamespace(adminGroup.Group("namespace"))
		h.registerConfig(adminGroup.Group("config"))
	}

	h.registerMetrics(g.Group("metrics"))
	h.registerDebug(g.Group("debug"))
	h.registerBackend(g.Group("backend"))
	h.registerTraffic(g.Group("traffic"))
}

func (h *Server) Close() error {
	err := h.listener.Close()
	h.wg.Wait()
	h.grpc.Stop()
	return err
}
