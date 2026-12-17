// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package cmd

import (
	"bytes"
	"errors"
	"testing"
	"time"

	pnet "github.com/pingcap/tiproxy/pkg/proxy/net"
	"github.com/stretchr/testify/require"
)

func TestEncode(t *testing.T) {
	tests := []struct {
		payload []byte
		cmd     pnet.Command
		psID    uint32
		psText  string
	}{
		{
			cmd:     pnet.ComQuery,
			payload: []byte("select 1"),
		},
		{
			cmd:     pnet.ComStmtSendLongData,
			payload: []byte{0x01, 0x02, 0x03},
		},
		{
			cmd:     pnet.ComStmtSendLongData,
			payload: []byte("1\n2\n3"),
		},
		{
			cmd:     pnet.ComStmtExecute,
			payload: []byte("1\n2\n"),
			psID:    123,
			psText:  "select \n\"\"",
		},
		{
			cmd: pnet.ComQuit,
		},
	}

	var buf bytes.Buffer
	cmds := make([]*Command, 0, len(tests))
	encoder := NewCmdEncoder(FormatNative)
	for i, test := range tests {
		packet := append([]byte{byte(test.cmd)}, test.payload...)
		now := time.Now()
		cmd := NewCommand(packet, now, 100)
		cmd.CapturedPsID = test.psID
		cmd.PreparedStmt = test.psText
		require.NoError(t, encoder.Encode(cmd, &buf), "case %d", i)
		cmds = append(cmds, cmd)
	}

	mr := mockReader{data: buf.Bytes()}
	decoder := NewNativeDecoder()
	for i := range tests {
		cmd := cmds[i]
		newCmd, err := decoder.Decode(&mr)
		require.NoError(t, err, "case %d, buf: %s", i, buf.String())
		require.True(t, cmd.Equal(newCmd), "case %d, buf: %s", i, buf.String())
		require.Equal(t, cmd.CapturedPsID, newCmd.CapturedPsID, "case %d, buf: %s", i, buf.String())
		require.Equal(t, cmd.PreparedStmt, newCmd.PreparedStmt, "case %d, buf: %s", i, buf.String())
	}
}

func TestNativeDecodePreservesReadError(t *testing.T) {
	readErr := errors.New("file authentication failed")
	for _, packet := range [][]byte{{pnet.ComQuery.Byte(), '1'}, {pnet.ComQuit.Byte()}} {
		var buf bytes.Buffer
		require.NoError(t, NewNativeEncoder().Encode(NewCommand(packet, time.Now(), 1), &buf))
		reader := &readErrorReader{mockReader: mockReader{data: buf.Bytes()}, err: readErr}
		_, err := NewNativeDecoder().Decode(reader)
		require.ErrorIs(t, err, readErr)
	}
}

type readErrorReader struct {
	mockReader
	err error
}

func (r *readErrorReader) Read([]byte) (string, int, error) {
	return "", 0, r.err
}

func TestDecodeError(t *testing.T) {
	tests := []string{
		`select 1`,
		`select 1
`,
		`# Time:2024-08-28T18:51:20.477067+08:00
`,
		`# Time: 100
# Conn_ID: 100
# Payload_len: 8
select 1`,
		`# Time: 2024-08-28T18:51:20.477067+08:00
# Conn_ID: abc
# Payload_len: 8
select 1`,
		`# Time: 2024-08-28T18:51:20.477067+08:00
# Conn_ID: 100
# Type: abc
# Payload_len: 8
select 1`,
		`# Time: 2024-08-28T18:51:20.477067+08:00
# Time: 2024-08-28T18:51:20.477067+08:00
# Conn_ID: 100
# Payload_len: 8
select 1`,
		`# Time: 2024-08-28T18:51:20.477067+08:00
# Conn_ID: 100
`,
		`# Time: 2024-08-28T18:51:20.477067+08:00
# Payload_len: 8
select 1
`,
		`# Conn_ID: 100
# Payload_len: 8
select 1
`,
		`# Conn_ID: 100
# Payload_len: 100
select 1
`,
		`# Time: 2024-08-28T18:51:20.477067+08:00
# Conn_ID: 100
# Payload_len: 100
select 1
`,
		`# Time: 
# Conn_ID: 100
# Payload_len: 8
select 1
`,
		`# Time: 2024-08-28T18:51:20.477067+08:00
# Conn_ID: 100
# Payload_len: 0
`,
		`# Time: 2024-08-28T18:51:20.477067+08:00
# Conn_ID: 100
# Payload_len: abc
`,
	}

	for _, test := range tests {
		mr := mockReader{data: []byte(test)}
		decoder := NewNativeDecoder()
		_, err := decoder.Decode(&mr)
		require.Error(t, err, test)
	}
}

func TestNativeDecodeErrorsDoNotExposeSensitiveInput(t *testing.T) {
	const secret = "native-sensitive-value"
	tests := []string{
		secret + "\n",
		"# Time: " + secret + "\n",
		`# Prepared_stmt: "select '` + secret + "\n",
	}

	for _, input := range tests {
		decoder := NewNativeDecoder()
		_, err := decoder.Decode(&mockReader{data: []byte(input), filename: "native.log"})
		require.Error(t, err)
		require.NotContains(t, err.Error(), secret)
	}
}

func TestDecodeNativeWithCommandStartTime(t *testing.T) {
	tests := []struct {
		lines string
		cmds  []*Command
	}{
		{
			lines: `# Time: 2024-08-28T18:51:20.477067+08:10
# Conn_ID: 100
# Payload_len: 8
select 1
# Time: 2024-08-28T18:51:21.477067+08:10
# Conn_ID: 100
# Payload_len: 8
select 2
`,
			cmds: []*Command{
				{
					Type:    pnet.ComQuery,
					ConnID:  100,
					Payload: append([]byte{pnet.ComQuery.Byte()}, []byte("select 2")...),
					StartTs: time.Date(2024, 8, 28, 18, 51, 21, 477067000, time.FixedZone("", 8*3600+600)),
					Line:    1,
					Success: true,
				},
			},
		},
	}

	commandStartTime := time.Date(2024, 8, 28, 18, 51, 21, 0, time.FixedZone("", 8*3600+600))
	for i, test := range tests {
		decoder := NewNativeDecoder()
		decoder.SetCommandStartTime(commandStartTime)
		mr := mockReader{data: []byte(test.lines), filename: "my/file"}
		for j, cmd := range test.cmds {
			newCmd, err := decoder.Decode(&mr)
			require.NoError(t, err, "case %d-%d", i, j)
			cmd.FileName = "my/file"
			require.True(t, cmd.Equal(newCmd), "case %d-%d", i, j)
		}
	}
}
