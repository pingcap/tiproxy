// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package cmd

import (
	"bytes"
	"testing"
	"time"

	"github.com/pingcap/tiproxy/lib/config"
	pnet "github.com/pingcap/tiproxy/pkg/proxy/net"
	"github.com/stretchr/testify/require"
)

func TestEncode(t *testing.T) {
	tests := []struct {
		payload []byte
		cmd     pnet.Command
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
		},
		{
			cmd: pnet.ComQuit,
		},
	}

	var buf bytes.Buffer
	cmds := make([]*Command, 0, len(tests))
	for i, test := range tests {
		packet := append([]byte{byte(test.cmd)}, test.payload...)
		now := time.Now()
		cmd := NewCommand(packet, now, 100)
		require.NoError(t, cmd.Encode(&buf), "case %d", i)
		cmds = append(cmds, cmd)
	}

	mr := mockReader{data: buf.Bytes()}
	for i := range tests {
		cmd := cmds[i]
		newCmd := &Command{}
		require.NoError(t, newCmd.Decode(&mr), "case %d, buf: %s", i, buf.String())
		require.True(t, cmd.Equal(newCmd), "case %d, buf: %s", i, buf.String())
	}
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
		cmd := &Command{}
		require.Error(t, cmd.Decode(&mr), test)
	}
}

func TestDecodeErrorsDoNotExposeSensitiveInput(t *testing.T) {
	const secret = "native-sensitive-value"
	for _, input := range []string{
		secret + "\n",
		"# " + secret + "\n",
		"# Time: " + secret + "\n",
		"# Conn_ID: " + secret + "\n",
		"# Payload_len: " + secret + "\n",
	} {
		command := &Command{}
		err := command.Decode(&mockReader{data: []byte(input)})
		require.Error(t, err)
		require.NotContains(t, err.Error(), secret)
	}
}

func TestDigest(t *testing.T) {
	cmd1 := NewCommand(append([]byte{pnet.ComQuery.Byte()}, []byte("select 1")...), time.Now(), 100)
	require.NotEmpty(t, cmd1.Digest())
	require.Equal(t, "select 1", cmd1.QueryText())

	cmd2 := NewCommand(append([]byte{pnet.ComQuery.Byte()}, []byte("select 2")...), time.Now(), 100)
	require.Equal(t, cmd1.Digest(), cmd2.Digest())

	cmd3 := NewCommand(append([]byte{pnet.ComFieldList.Byte()}, []byte("xxx")...), time.Now(), 100)
	require.Empty(t, cmd3.Digest())

	cmd4 := NewCommand(append([]byte{pnet.ComStmtPrepare.Byte()}, []byte("select ?")...), time.Now(), 100)
	require.Equal(t, cmd1.Digest(), cmd4.Digest())
	require.Equal(t, "select ?", cmd4.QueryText())

	data, err := pnet.MakeExecuteStmtRequest(1, []any{1}, true)
	require.NoError(t, err)
	cmd5 := NewCommand(data, time.Now(), 100)
	cmd5.PreparedStmt = "select ?"
	cmd5.Params = []any{1}
	require.Equal(t, cmd1.Digest(), cmd5.Digest())
	require.Equal(t, "select ? params=[1]", cmd5.QueryText())
}

func TestRedactedQueryText(t *testing.T) {
	query := NewCommand(append([]byte{pnet.ComQuery.Byte()}, []byte("select * from t where name = 'alice' and id = 10")...), time.Time{}, 1)
	require.Equal(t, "select * from t where name = 'alice' and id = 10", query.RedactedQueryText(config.RedactInfoLogOff))
	require.Equal(t, "select * from `t` where `name` = ? and `id` = ?", query.RedactedQueryText(config.RedactInfoLogOn))
	require.Equal(t, "select * from `t` where `name` = ? and `id` = ?", query.RedactedQueryText(config.RedactInfoLogType(99)))
	require.Equal(t, "select * from `t` where `name` = ‹alice› and `id` = ‹10›", query.RedactedQueryText(config.RedactInfoLogMarker))

	execute := NewCommand([]byte{pnet.ComStmtExecute.Byte()}, time.Time{}, 1)
	execute.PreparedStmt = "select * from t where id = ?"
	execute.Params = []any{int64(7), "alice", nil}
	require.Equal(t, "select * from t where id = ? params=[7 alice <nil>]", execute.RedactedQueryText(config.RedactInfoLogOff))
	require.Equal(t, "select * from `t` where `id` = ? params=[? ? ?]", execute.RedactedQueryText(config.RedactInfoLogOn))
	require.Equal(t, "select * from `t` where `id` = ? params=[‹7› ‹alice› ‹<nil>›]", execute.RedactedQueryText(config.RedactInfoLogMarker))

	execute.Params = []any{"a‹b›c"}
	require.Equal(t, "select * from `t` where `id` = ? params=[‹a‹‹b››c›]", execute.RedactedQueryText(config.RedactInfoLogMarker))

	prepare := NewCommand(append([]byte{pnet.ComStmtPrepare.Byte()}, []byte("select * from t where id = ?")...), time.Time{}, 1)
	require.Equal(t, "select * from `t` where `id` = ?", prepare.RedactedQueryText(config.RedactInfoLogOn))

	other := NewCommand([]byte{pnet.ComFieldList.Byte()}, time.Time{}, 1)
	require.Empty(t, other.RedactedQueryText(config.RedactInfoLogOn))
	require.Empty(t, (*Command)(nil).RedactedQueryText(config.RedactInfoLogOff))
}
