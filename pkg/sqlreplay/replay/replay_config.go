// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package replay

import (
	"encoding/json"
	"net"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/errors"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/cmd"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/conn"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/report"
	"github.com/pingcap/tiproxy/pkg/sqlreplay/store"
)

type ReplayConfig struct {
	Format   cmd.TrafficFormat
	Input    string
	Username string
	Password string `json:"-"`
	// KeyFile authenticates meta. The encryption method is taken from that meta.
	// Replay has no method override and does not read the previous AES-256-CTR files.
	KeyFile string
	// PreviousKeyFiles are older operator keys kept so captures signed before a
	// rotation can still be authenticated and decrypted.
	PreviousKeyFiles []string
	// It's specified when executing with the statement `TRAFFIC REPLAY` so that all TiProxy instances
	// use the same start time and the time acts as the job ID.
	StartTime     time.Time
	Speed         float64
	ReadOnly      bool
	encryptionKey []byte
	// CommandStartTime is the start time of the command being replayed. It's different from StartTime,
	// which means the start time of the whole replay job.
	CommandStartTime time.Time
	// CommandEndTime is the end time of the command being replayed. This config is only valid for audit
	// log plugin format.
	CommandEndTime time.Time
	// IgnoreErrs indicates whether to ignore decoding errors.
	// The errors are just printed if true, otherwise the replayer stops.
	IgnoreErrs bool
	// BufSize is the size of the buffer for reordering commands from audit files. 0 means no buffering.
	BufSize int
	// PSCloseStrategy defines when to close the prepared statements.
	PSCloseStrategy cmd.PSCloseStrategy
	// DryRun indicates whether to actually execute the commands.
	DryRun bool
	// CheckPointFilePath is the path to the file that stores the current state of the replay
	CheckPointFilePath string
	// Dynamic defines whether the input is dynamic, e.g. a path prefix.
	DynamicInput bool
	// ReplayerCount is the total number of replayers which share the same dynamic input. The count
	// and index is used to determine whether this replayer should process a new
	ReplayerCount uint64
	// ReplayerIndex is the index of this replayer among all replayers.
	ReplayerIndex uint64
	// OutputPath is the path to output replayed sql.
	OutputPath string
	// Addr overrides the standalone replayer's downstream for this job only.
	Addr string
	// FilterCommandWithRetry indicates whether to filter out commands that are retries according to the audit log.
	FilterCommandWithRetry bool
	// UserAllowlist is only used for audit log plugin format. When non-empty, lines whose [USER=...] value
	// is not in this list are ignored (comma-separated in HTTP form; repeated or comma-separated CLI flag).
	// Matching is case-insensitive; HTTP form values are stored lowercased, and the audit decoder lowercases for lookup.
	UserAllowlist []string
	// WaitOnEOF indicates whether the replayer waits for the next file when no more files.
	WaitOnEOF bool
	// AllowedDirs is the traffic-path allowlist snapshotted when the job starts.
	// Nil means a one-shot caller with no allowlist. A non-nil empty list allows
	// no local input directory.
	AllowedDirs []string `json:"-"`
	// ConfigGetter reads the current config while report rows and exec info logs are written.
	ConfigGetter config.ConfigGetter `json:"-"`
	// the following fields are for testing
	readers           []cmd.LineReader
	report            report.Report
	connCreator       conn.ConnCreator
	abortThreshold    int64
	slowDownThreshold int64
	slowDownFactor    time.Duration
	reportLogInterval time.Duration
}

func (cfg ReplayConfig) redactInfoLog() config.RedactInfoLogType {
	if cfg.ConfigGetter == nil {
		return config.RedactInfoLogOn
	}
	current := cfg.ConfigGetter.GetConfig()
	if current == nil {
		return config.RedactInfoLogOn
	}
	return current.Security.RedactInfoLog
}

var (
	replayHostLabel = regexp.MustCompile(`^[a-zA-Z0-9_]([a-zA-Z0-9_-]{0,61}[a-zA-Z0-9_])?$`)
	replayIPZone    = regexp.MustCompile(`^[a-zA-Z0-9_.-]+$`)
)

// NormalizeAddr trims and validates a downstream host:port without resolving it.
func NormalizeAddr(addr string) (string, error) {
	addr = strings.TrimSpace(addr)
	if !validReplayAddr(addr) {
		return "", errors.New("invalid addr: expected host:port with a port between 1 and 65535")
	}
	return addr, nil
}

func validReplayAddr(addr string) bool {
	if ap, err := netip.ParseAddrPort(addr); err == nil {
		zone := ap.Addr().Zone()
		return ap.Port() != 0 && (zone == "" || replayIPZone.MatchString(zone))
	}

	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if n, parseErr := strconv.ParseUint(port, 10, 16); parseErr == nil {
		if n == 0 {
			return false
		}
	} else if len(port) == 0 || (port[0] < 'A' || port[0] > 'Z') && (port[0] < 'a' || port[0] > 'z') {
		return false
	} else if p, lookupErr := net.LookupPort("tcp", port); lookupErr != nil || p == 0 {
		// Accept a service name that the host services database maps to a nonzero port.
		return false
	}
	if ip, parseErr := netip.ParseAddr(host); parseErr == nil {
		zone := ip.Zone()
		return zone == "" || replayIPZone.MatchString(zone)
	}
	// Brackets are only valid around an IP address.
	if strings.HasPrefix(addr, "[") {
		return false
	}
	// Don't accept a malformed IPv4 literal as a DNS name.
	host = strings.TrimSuffix(host, ".")
	if len(host) > 253 || strings.Trim(host, "0123456789.") == "" {
		return false
	}
	for label := range strings.SplitSeq(host, ".") {
		if !replayHostLabel.MatchString(label) {
			return false
		}
	}
	return true
}

func (cfg *ReplayConfig) Validate() ([]storeapi.Storage, error) {
	if cfg.Input == "" {
		return nil, errors.New("input is required")
	}
	inputs := strings.Split(cfg.Input, ",")
	if len(inputs) > 1 && !cfg.Format.IsAuditLogFormat() {
		return nil, errors.New("only `audit_log_plugin` format supports multiple input files")
	}
	var storages []storeapi.Storage
	var err error
	for _, input := range inputs {
		// The caller closes storages returned with a later validation error.
		// Opening failures return none, so storages opened earlier must be closed here.
		rawInput := input
		var inputStorage storeapi.Storage
		if cfg.DynamicInput {
			input, err = DirForInput(input)
			if err != nil {
				closeStorages(storages)
				return nil, errors.Wrapf(publicStorageErr(err), "invalid input url %s", RedactStorageList(rawInput))
			}
		}
		inputStorage, err = store.NewStorage(input)
		if err != nil {
			closeStorages(storages)
			return nil, errors.Wrapf(publicStorageErr(err), "invalid input %s", RedactStorageList(rawInput))
		}
		storages = append(storages, inputStorage)
	}
	if !cfg.DryRun && cfg.Username == "" {
		return storages, errors.New("username is required")
	}
	if cfg.Speed == 0 {
		cfg.Speed = 1
	} else if cfg.Speed < minSpeed || cfg.Speed > maxSpeed {
		return storages, errors.Errorf("speed should be between %f and %f", minSpeed, maxSpeed)
	}
	if cfg.BufSize < 0 || cfg.BufSize > maxBufSize {
		return storages, errors.Errorf("bufsize should be between 0 and %d", maxBufSize)
	}
	switch cfg.Format {
	case cmd.FormatAuditLogPlugin, cmd.FormatAuditLogExtension, cmd.FormatNative, "":
	default:
		return storages, errors.Errorf("invalid traffic file format %s", cfg.Format)
	}
	// Maybe there's a time bias between TiDB and TiProxy, so add one minute.
	now := time.Now()
	if cfg.StartTime.IsZero() {
		return storages, errors.New("start time is not specified")
	} else if cfg.StartTime.Add(time.Minute).Before(now) {
		return storages, errors.New("start time should not be in the past")
	}
	if cfg.abortThreshold == 0 {
		cfg.abortThreshold = abortThreshold
	}
	if cfg.slowDownThreshold == 0 {
		cfg.slowDownThreshold = slowDownThreshold
	}
	if cfg.slowDownFactor == 0 {
		cfg.slowDownFactor = slowDownFactor
	}
	if cfg.reportLogInterval == 0 {
		cfg.reportLogInterval = reportLogInterval
	}
	if cfg.Format == cmd.FormatNative && cfg.PSCloseStrategy != cmd.PSCloseStrategyDirected {
		return storages, errors.New("only `directed` prepared statement close strategy is supported for `native` format")
	}
	switch cfg.PSCloseStrategy {
	case cmd.PSCloseStrategyAlways, cmd.PSCloseStrategyDirected, cmd.PSCloseStrategyNever:
	default:
		return storages, errors.Errorf("invalid prepared statement close strategy %s", cfg.PSCloseStrategy)
	}
	if !cfg.Format.IsAuditLogFormat() && !cfg.CommandEndTime.IsZero() {
		return storages, errors.New("command end time is only supported for `audit_log_plugin` format")
	}

	if cfg.Format == cmd.FormatAuditLogExtension {
		if cfg.PSCloseStrategy == cmd.PSCloseStrategyDirected {
			return storages, errors.New("prepared statement directed close strategy is not supported for audit log plugin v2 format")
		}
		if cfg.FilterCommandWithRetry {
			return storages, errors.New("filtering commands with retry is not supported for audit log plugin v2 format")
		}
	}

	if cfg.DynamicInput {
		if len(storages) != 1 {
			return storages, errors.New("dynamic input cannot be enabled with more than one input")
		}
		if cfg.ReplayerCount <= 0 {
			return storages, errors.New("dynamic input requires a valid replayer count")
		}
		if cfg.ReplayerIndex >= cfg.ReplayerCount {
			return storages, errors.New("dynamic input requires a valid replayer index")
		}
	}
	return storages, nil
}

// LoadFromCheckpoint loads the config from the checkpoint file.
func (cfg *ReplayConfig) LoadFromCheckpoint() error {
	if len(cfg.CheckPointFilePath) == 0 {
		return nil
	}

	file, err := store.OpenLocalFile(cfg.CheckPointFilePath, os.O_RDONLY, 0, cfg.AllowedDirs)
	if err != nil {
		// Allow the file to not exist.
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer file.Close()

	decoder := json.NewDecoder(file)
	var state replayCheckpoint
	if err := decoder.Decode(&state); err != nil {
		// Allow empty file.
		stat, err2 := file.Stat()
		if err2 != nil {
			return errors.Wrapf(err, "failed to stat checkpoint file %s", cfg.CheckPointFilePath)
		}
		if stat.Size() != 0 {
			return errors.Wrapf(err, "failed to decode checkpoint file %s", cfg.CheckPointFilePath)
		}
	}

	if state.CurCmdTs > 0 {
		cfg.CommandStartTime = time.Unix(0, state.CurCmdTs)
	}
	// Only load `CommandEndTime` for `audit_log_plugin` format, or it'll not pass validation.
	if state.CurCmdEndTs > 0 && cfg.Format.IsAuditLogFormat() {
		cfg.CommandEndTime = time.Unix(0, state.CurCmdEndTs)
	}
	return nil
}

// String returns the replay config as JSON without the TiDB password or
// credentials embedded in storage URLs.
// zap.Any prefers fmt.Stringer, and the TiDB text encoder then writes that JSON
// as one escaped field. An ObjectMarshaler would nest brackets inside the field.
func (cfg ReplayConfig) String() string {
	view := cfg
	view.Password = ""
	view.encryptionKey = nil
	view.Input = RedactStorageList(cfg.Input)
	view.OutputPath = RedactStorageURL(cfg.OutputPath)
	raw, err := json.Marshal(view)
	if err != nil {
		return ""
	}
	return string(raw)
}

// RedactStorageList keeps the scheme, host, and path of one storage URL or each
// entry in a comma-separated list. Query parameters and userinfo are removed.
// Each entry is handled on its own so a leading local path does not hide a later URL.
func RedactStorageList(raw string) string {
	if raw == "" {
		return ""
	}
	parts := strings.Split(raw, ",")
	for i, part := range parts {
		parts[i] = RedactStorageURL(strings.TrimSpace(part))
	}
	return strings.Join(parts, ",")
}

// RedactStorageURL removes query parameters and userinfo from one storage URL.
func RedactStorageURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if i := strings.IndexAny(raw, "?#"); i >= 0 {
		raw = raw[:i]
	}
	if !strings.Contains(raw, "://") && !strings.Contains(raw, "@") {
		return raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "(invalid URL)"
	}
	u.User = nil
	return u.String()
}

// publicStorageErr drops raw URLs from parser errors. url.Parse puts the original
// URL, including userinfo, in the error text.
func publicStorageErr(err error) error {
	if err == nil {
		return nil
	}
	var uerr *url.Error
	if !errors.As(err, &uerr) {
		return err
	}
	if uerr.Err == nil {
		return errors.New("invalid URL")
	}
	return errors.New(uerr.Err.Error())
}

func closeStorages(storages []storeapi.Storage) {
	for _, storage := range storages {
		if storage != nil {
			storage.Close()
		}
	}
}
