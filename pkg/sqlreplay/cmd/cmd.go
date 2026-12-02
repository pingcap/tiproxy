// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package cmd

import (
	"bytes"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tiproxy/lib/config"
	"github.com/pingcap/tiproxy/lib/util/errors"
	pnet "github.com/pingcap/tiproxy/pkg/proxy/net"
	"github.com/pingcap/tiproxy/pkg/util/redact"
	"github.com/siddontang/go/hack"
)

const (
	commonKeyPrefix = "# "
	commonKeySuffix = ": "
	keyStartTs      = "# Time: "
	keyConnID       = "# Conn_ID: "
	keyType         = "# Cmd_type: "
	keySuccess      = "# Success: "
	keyPayloadLen   = "# Payload_len: "
)

type LineReader interface {
	String() string
	ReadLine() ([]byte, string, int, error)
	Read([]byte) (string, int, error)
	Close()
}

<<<<<<< HEAD
=======
func NewCmdEncoder(_ TrafficFormat) CmdEncoder {
	// Only support writing native format
	return NewNativeEncoder()
}

type CmdEncoder interface {
	Encode(c *Command, writer *bytes.Buffer) error
}

func NewCmdDecoder(format TrafficFormat, dedup *DeDup, lg *zap.Logger) CmdDecoder {
	switch format {
	case FormatAuditLogPlugin:
		return NewAuditLogPluginDecoder(dedup, lg)
	case FormatAuditLogExtension:
		return NewAuditLogExtensionDecoder(lg)
	default:
		return NewNativeDecoder()
	}
}

type CmdDecoder interface {
	// Decode errors can be exposed in replay logs and task status. Implementations must not include
	// raw source lines, SQL text, or parameter values in the returned error.
	Decode(reader LineReader) (c *Command, err error)

	SetCommandStartTime(t time.Time)
}

>>>>>>> b109b125 (*: Support security.redact-info-log to redact logs (#1438))
type Command struct {
	PreparedStmt string
	Params       []any
	digest       string
	// Payload starts with command type so that replay can reuse this byte array.
	Payload  []byte
	StartTs  time.Time
	ConnID   uint64
	Type     pnet.Command
	Succeess bool
}

func NewCommand(packet []byte, startTs time.Time, connID uint64) *Command {
	if len(packet) == 0 {
		return nil
	}
	// TODO: handle load infile specially
	return &Command{
		Payload:  packet,
		StartTs:  startTs,
		ConnID:   connID,
		Type:     pnet.Command(packet[0]),
		Succeess: true,
	}
}

func (c *Command) Equal(that *Command) bool {
	if that == nil {
		return false
	}
	return c.StartTs.Equal(that.StartTs) &&
		c.ConnID == that.ConnID &&
		c.Type == that.Type &&
		c.Succeess == that.Succeess &&
		bytes.Equal(c.Payload, that.Payload)
}

func (c *Command) Validate(filename string, lineIdx int) error {
	if c.StartTs.IsZero() {
		return errors.Errorf("%s, line %d: no start time", filename, lineIdx)
	}
	if c.ConnID == 0 {
		return errors.Errorf("%s, line %d: no connection id", filename, lineIdx)
	}
	if len(c.Payload) == 0 {
		return errors.Errorf("%s, line %d: no payload", filename, lineIdx)
	}
	return nil
}

func (c *Command) Encode(writer *bytes.Buffer) error {
	var err error
	if err = writeString(keyStartTs, c.StartTs.Format(time.RFC3339Nano), writer); err != nil {
		return err
	}
	if err = writeString(keyConnID, strconv.FormatUint(c.ConnID, 10), writer); err != nil {
		return err
	}
	if c.Type != pnet.ComQuery {
		if err = writeString(keyType, c.Type.String(), writer); err != nil {
			return err
		}
	}
	if !c.Succeess {
		if err = writeString(keySuccess, "false", writer); err != nil {
			return err
		}
	}
	// `Payload_len` doesn't include the command type.
	if err = writeString(keyPayloadLen, strconv.Itoa(len(c.Payload[1:])), writer); err != nil {
		return err
	}
	// Unlike TiDB slow log, the payload is binary because StmtExecute can't be transformed to a SQL.
	if len(c.Payload) > 1 {
		if _, err = writer.Write(c.Payload[1:]); err != nil {
			return errors.WithStack(err)
		}
	}
	if err = writer.WriteByte('\n'); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

func (c *Command) Decode(reader LineReader) error {
	c.Succeess = true
	c.Type = pnet.ComQuery
	for {
		line, filename, lineIdx, err := reader.ReadLine()
		if err != nil {
			return err
		}
		if !strings.HasPrefix(hack.String(line), commonKeyPrefix) {
			return errors.Errorf("%s, line %d: line doesn't start with '%s': %s", filename, lineIdx, commonKeyPrefix, line)
		}
		idx := strings.Index(hack.String(line), commonKeySuffix)
		if idx < 0 {
			return errors.Errorf("%s, line %d: '%s' is not found in line: %s", filename, lineIdx, commonKeySuffix, line)
		}
		idx += len(commonKeySuffix)
		key := hack.String(line[:idx])
		value := hack.String(line[idx:])
		if len(value) == 0 {
			return errors.Errorf("%s, line %d: value is empty in line: %s", filename, lineIdx, line)
		}
		switch key {
		case keyStartTs:
			if !c.StartTs.IsZero() {
				return errors.Errorf("%s, line %d: redundant Time: %s, Time was %v", filename, lineIdx, line, c.StartTs)
			}
			c.StartTs, err = time.Parse(time.RFC3339Nano, value)
			if err != nil {
				return errors.Errorf("%s, line %d: parsing Time failed: %s", filename, lineIdx, line)
			}
		case keyConnID:
			if c.ConnID > 0 {
				return errors.Errorf("%s, line %d: redundant Conn_ID: %s, Conn_ID was %d", filename, lineIdx, line, c.ConnID)
			}
			c.ConnID, err = strconv.ParseUint(value, 10, 64)
			if err != nil {
				return errors.Errorf("%s, line %d: parsing Conn_ID failed: %s", filename, lineIdx, line)
			}
		case keyType:
			if c.Type != pnet.ComQuery {
				return errors.Errorf("%s, line %d: redundant Cmd_type: %s, Cmd_type was %v", filename, lineIdx, line, c.Type)
			}
			c.Type = pnet.CommandFromString(value)
		case keySuccess:
			c.Succeess = value == "true"
		case keyPayloadLen:
			var payloadLen int
			if payloadLen, err = strconv.Atoi(value); err != nil {
				return errors.Errorf("parsing Payload_len failed: %s", line)
			}
			c.Payload = make([]byte, payloadLen+1)
			c.Payload[0] = c.Type.Byte()
			if payloadLen > 0 {
				if filename, lineIdx, err = reader.Read(c.Payload[1:]); err != nil {
					return errors.Errorf("%s, line %d: reading Payload failed: %s", filename, lineIdx, err.Error())
				}
			}
			// skip '\n'
			var data [1]byte
			if filename, lineIdx, err = reader.Read(data[:]); err != nil {
				if !errors.Is(err, io.EOF) {
					return errors.Errorf("%s, line %d: skipping new line failed: %s", filename, lineIdx, err.Error())
				}
				return err
			}
			if data[0] != '\n' {
				return errors.Errorf("%s, line %d: expected new line, but got: %s", filename, lineIdx, line)
			}
			if err = c.Validate(filename, lineIdx); err != nil {
				return err
			}
			return nil
		}
	}
}

func (c *Command) Digest() string {
	if len(c.digest) == 0 {
		switch c.Type {
		case pnet.ComQuery, pnet.ComStmtPrepare:
			stmt := hack.String(c.Payload[1:])
			_, digest := parser.NormalizeDigest(stmt)
			c.digest = digest.String()
		case pnet.ComStmtExecute:
			_, digest := parser.NormalizeDigest(c.PreparedStmt)
			c.digest = digest.String()
		}
	}
	return c.digest
}

func (c *Command) QueryText() string {
	switch c.Type {
	case pnet.ComQuery, pnet.ComStmtPrepare:
		return string(c.Payload[1:])
	case pnet.ComStmtExecute:
		return fmt.Sprintf("%s params=%v", c.PreparedStmt, c.Params)
	}
	return ""
}

<<<<<<< HEAD
func writeString(key, value string, writer *bytes.Buffer) error {
	var err error
	if _, err = writer.WriteString(key); err != nil {
		return errors.WithStack(err)
	}
	if _, err = writer.WriteString(value); err != nil {
		return errors.WithStack(err)
	}
	if err = writer.WriteByte('\n'); err != nil {
		return errors.WithStack(err)
	}
	return nil
=======
// RedactedQueryText returns the statement text stored in traffic replay report tables.
func (c *Command) RedactedQueryText(mode config.RedactInfoLogType) string {
	if c == nil {
		return ""
	}
	switch c.Type {
	case pnet.ComQuery, pnet.ComStmtPrepare:
		if len(c.Payload) == 0 {
			return ""
		}
		return redact.NormalizeSQL(string(c.Payload[1:]), mode)
	case pnet.ComStmtExecute:
		return fmt.Sprintf("%s params=%s", redact.NormalizeSQL(c.PreparedStmt, mode), redact.ParamsText(c.Params, mode))
	case pnet.ComStmtClose, pnet.ComStmtSendLongData, pnet.ComStmtReset, pnet.ComStmtFetch:
		return redact.NormalizeSQL(c.PreparedStmt, mode)
	default:
		return ""
	}
>>>>>>> b109b125 (*: Support security.redact-info-log to redact logs (#1438))
}
