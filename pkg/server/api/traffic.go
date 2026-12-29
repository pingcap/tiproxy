// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/capture"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/cmd"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/manager"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/replay"
	"go.uber.org/zap"
)

func (h *Server) registerTraffic(group *gin.RouterGroup) {
	group.POST("/capture", h.TrafficCapture)
	group.POST("/replay", h.TrafficReplay)
	group.POST("/cancel", h.TrafficCancel)
	group.GET("/show", h.TrafficShow)
}

func (h *Server) TrafficCapture(c *gin.Context) {
	globalCfg := h.mgr.CfgMgr.GetConfig()
	if !globalCfg.EnableTrafficReplay {
		c.String(http.StatusBadRequest, "traffic capture is disabled")
		return
	}

	cfg := capture.CaptureConfig{}
	output, err := ResolveTrafficPath(globalCfg.TrafficReplay.AllowedDirs, c.PostForm("output"))
	if err != nil {
		h.rejectTrafficPath(c, "output", c.PostForm("output"), err)
		return
	}
	cfg.Output = output
	cfg.AllowedDirs = snapshotAllowedDirs(globalCfg.TrafficReplay.AllowedDirs)
	if durationStr := c.PostForm("duration"); durationStr != "" {
		duration, err := time.ParseDuration(durationStr)
		if err != nil {
			c.String(http.StatusBadRequest, err.Error())
			return
		}
		cfg.Duration = duration
	}
	cfg.EncryptionMethod = c.PostForm("encrypt-method")

	compress := true
	if compressStr := c.PostForm("compress"); compressStr != "" {
		var err error
		if compress, err = strconv.ParseBool(compressStr); err != nil {
			h.lg.Warn("parsing argument 'compress' error, using true", zap.String("compress", c.PostForm("compress")), zap.Error(err))
			compress = true
		}
	}
	cfg.Compress = compress
	cfg.KeyFile = globalCfg.Security.EncryptionKeyPath
	if startTimeStr := c.PostForm("start-time"); startTimeStr != "" {
		startTime, err := time.Parse(time.RFC3339, startTimeStr)
		if err != nil {
			c.String(http.StatusBadRequest, err.Error())
			return
		}
		cfg.StartTime = startTime
	} else {
		cfg.StartTime = time.Now()
	}

	if err := h.mgr.ReplayJobMgr.StartCapture(cfg); err != nil {
		c.String(http.StatusInternalServerError, err.Error())
		return
	}
	c.String(http.StatusOK, "capture started")
}

func (h *Server) TrafficReplay(c *gin.Context) {
	globalCfg := h.mgr.CfgMgr.GetConfig()
	if !globalCfg.EnableTrafficReplay {
		c.String(http.StatusBadRequest, "traffic replay is disabled")
		return
	}

	cfg := replay.ReplayConfig{}
	input, err := ResolveTrafficInputs(globalCfg.TrafficReplay.AllowedDirs, c.PostForm("input"))
	if err != nil {
		h.rejectTrafficPath(c, "input", c.PostForm("input"), err)
		return
	}
	cfg.Input = input
	cfg.AllowedDirs = snapshotAllowedDirs(globalCfg.TrafficReplay.AllowedDirs)
	if speedStr := c.PostForm("speed"); speedStr != "" {
		speed, err := strconv.ParseFloat(speedStr, 64)
		if err != nil {
			c.String(http.StatusBadRequest, err.Error())
			return
		}
		cfg.Speed = speed
	}
	if startTimeStr := c.PostForm("start-time"); startTimeStr != "" {
		startTime, err := time.Parse(time.RFC3339, startTimeStr)
		if err != nil {
			c.String(http.StatusBadRequest, err.Error())
			return
		}
		cfg.StartTime = startTime
	} else {
		cfg.StartTime = time.Now()
	}
	cfg.Username = c.PostForm("username")
	cfg.Password = c.PostForm("password")
	if cfg.Password != "" && !replayPasswordTransportOK(c.Request) {
		c.String(http.StatusBadRequest, "traffic replay password requires TLS or a loopback client")
		return
	}
	cfg.Format = cmd.TrafficFormat(c.PostForm("format"))
	cfg.ReadOnly = strings.EqualFold(c.PostForm("readonly"), "true")
	cfg.IgnoreErrs = strings.EqualFold(c.PostForm("ignore-errs"), "true")
	cfg.KeyFile = globalCfg.Security.EncryptionKeyPath
	cfg.PreviousKeyFiles = globalCfg.Security.EncryptionPreviousKeyPaths
	// By default, if `cmdstarttime` is not specified, use zero time
	if cmdStartTimeStr := c.PostForm("cmdstarttime"); cmdStartTimeStr != "" {
		cmdStartTime, err := time.Parse(time.RFC3339, cmdStartTimeStr)
		if err != nil {
			cmdStartTime, err = time.Parse(time.RFC3339Nano, cmdStartTimeStr)
			if err != nil {
				c.String(http.StatusBadRequest, err.Error())
				return
			}
		}
		cfg.CommandStartTime = cmdStartTime
	}
	// By default, if `cmdendtime` is not specified, use zero time
	if cmdEndTimeStr := c.PostForm("cmdendtime"); cmdEndTimeStr != "" {
		cmdEndTime, err := time.Parse(time.RFC3339, cmdEndTimeStr)
		if err != nil {
			cmdEndTime, err = time.Parse(time.RFC3339Nano, cmdEndTimeStr)
			if err != nil {
				c.String(http.StatusBadRequest, err.Error())
				return
			}
		}
		cfg.CommandEndTime = cmdEndTime
	}
	cfg.BufSize, _ = strconv.Atoi(c.PostForm("bufsize"))
	cfg.PSCloseStrategy = cmd.PSCloseStrategy(c.PostForm("ps-close"))
	if cfg.PSCloseStrategy == "" {
		// set the default value to `directed`
		cfg.PSCloseStrategy = cmd.PSCloseStrategyDirected
	}

	checkpointPath, err := ResolveTrafficPath(globalCfg.TrafficReplay.AllowedDirs, c.PostForm("checkpointpath"))
	if err != nil {
		h.rejectTrafficPath(c, "checkpointpath", c.PostForm("checkpointpath"), err)
		return
	}
	cfg.CheckPointFilePath = checkpointPath
	cfg.DynamicInput = strings.EqualFold(c.PostForm("dynamicinput"), "true")
	if replayerCountStr := c.PostForm("replayercount"); replayerCountStr != "" {
		replayerCount, err := strconv.ParseUint(replayerCountStr, 10, 64)
		if err != nil {
			c.String(http.StatusBadRequest, err.Error())
			return
		}
		cfg.ReplayerCount = replayerCount
	}
	if replayerIndexStr := c.PostForm("replayerindex"); replayerIndexStr != "" {
		replayerIndex, err := strconv.ParseUint(replayerIndexStr, 10, 64)
		if err != nil {
			c.String(http.StatusBadRequest, err.Error())
			return
		}
		cfg.ReplayerIndex = replayerIndex
	}
	outputPath, err := ResolveTrafficPath(globalCfg.TrafficReplay.AllowedDirs, c.PostForm("outputpath"))
	if err != nil {
		h.rejectTrafficPath(c, "outputpath", c.PostForm("outputpath"), err)
		return
	}
	cfg.OutputPath = outputPath
	if addr := c.PostForm("addr"); addr != "" {
		cfg.Addr, err = replay.NormalizeAddr(addr)
		if err != nil {
			c.String(http.StatusBadRequest, err.Error())
			return
		}
	}
	cfg.DryRun = strings.EqualFold(c.PostForm("dryrun"), "true")
	cfg.FilterCommandWithRetry = strings.EqualFold(c.PostForm("filtercommandwithretry"), "true")
	if wl := strings.TrimSpace(c.PostForm("user-allowlist")); wl != "" {
		for _, part := range strings.Split(wl, ",") {
			if u := strings.TrimSpace(part); u != "" {
				cfg.UserAllowlist = append(cfg.UserAllowlist, strings.ToLower(u))
			}
		}
	}
	cfg.WaitOnEOF = strings.EqualFold(c.PostForm("wait-on-eof"), "true")
	// Dynamic replay reads DirForInput(input). That directory must stay inside an allowed directory.
	if cfg.DynamicInput && cfg.Input != "" {
		for _, part := range strings.Split(cfg.Input, ",") {
			parent, err := replay.DirForInput(part)
			if err != nil {
				h.rejectTrafficPath(c, "input", c.PostForm("input"), err)
				return
			}
			if err := TrafficPathAllowed(globalCfg.TrafficReplay.AllowedDirs, parent); err != nil {
				h.rejectTrafficPath(c, "input", c.PostForm("input"), err)
				return
			}
		}
	}
	h.lg.Info("request: traffic replay", zap.Any("cfg", cfg))

	if err := h.mgr.ReplayJobMgr.StartReplay(cfg); err != nil {
		c.String(http.StatusInternalServerError, err.Error())
		h.lg.Info("response: traffic replay", zap.Error(err))
		return
	}
	h.lg.Info("response: traffic replay")
	c.String(http.StatusOK, "replay started")
}

func (h *Server) rejectTrafficPath(c *gin.Context, field, raw string, err error) {
	h.lg.Warn("rejected traffic path",
		zap.String("field", field),
		zap.String("path", trafficPathForLog(raw)),
		zap.Error(err),
	)
	c.String(http.StatusBadRequest, ErrTrafficPath.Error())
}

// replayPasswordTransportOK allows a replay password on TLS, or on loopback HTTP
// for local administration. A remote plaintext request is rejected.
func replayPasswordTransportOK(r *http.Request) bool {
	if r.TLS != nil {
		return true
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func snapshotAllowedDirs(dirs []string) []string {
	if len(dirs) == 0 {
		return []string{}
	}
	return slices.Clone(dirs)
}

// trafficPathForLog keeps object-store URLs out of the log. Those URLs can carry keys.
func trafficPathForLog(raw string) string {
	if strings.Contains(raw, "://") || strings.Contains(raw, "@") || strings.Contains(raw, "?") {
		return "(rejected url)"
	}
	return raw
}

func (h *Server) TrafficCancel(c *gin.Context) {
	globalCfg := h.mgr.CfgMgr.GetConfig()
	if !globalCfg.EnableTrafficReplay {
		c.String(http.StatusBadRequest, "traffic cancel is disabled")
		return
	}

	cfg := manager.CancelConfig{}
	cfg.Type = manager.Capture | manager.Replay
	if tp := c.PostForm("type"); tp != "" {
		switch strings.ToLower(tp) {
		case "capture":
			cfg.Type = manager.Capture
		case "replay":
			cfg.Type = manager.Replay
		}
	}
	cfg.Graceful = strings.EqualFold(c.PostForm("graceful"), "true")
	if timeoutStr := c.PostForm("timeout"); timeoutStr != "" {
		timeout, err := time.ParseDuration(timeoutStr)
		if err != nil {
			c.String(http.StatusBadRequest, err.Error())
			return
		}
		cfg.GracefulTimeout = timeout
	}
	h.lg.Info("request: traffic cancel", zap.Any("cfg", cfg))
	result := h.mgr.ReplayJobMgr.Stop(cfg)
	h.lg.Info("response: traffic cancel", zap.String("result", result))
	c.String(http.StatusOK, result)
}

func (h *Server) TrafficShow(c *gin.Context) {
	globalCfg := h.mgr.CfgMgr.GetConfig()
	if !globalCfg.EnableTrafficReplay {
		c.String(http.StatusBadRequest, "traffic show is disabled")
		return
	}

	result := h.mgr.ReplayJobMgr.Jobs()
	c.String(http.StatusOK, result)
}
