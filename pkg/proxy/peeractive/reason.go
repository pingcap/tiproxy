// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package peeractive

import (
	"fmt"
	"strconv"
	"strings"
)

// PeerClose is the notification delivered to a watch callback.
// It contains only what the poller can observe without reading SO_ERROR, so the
// connection's own read still sees the original socket error.
//
// On Linux, Events is the epoll event mask. Err stays nil: EPOLLERR means an
// errno is pending, and reading it would clear that errno for the connection.
// On kqueue, Events is the kevent flags and Fflags is the kevent fflags. Darwin
// reports the socket error in fflags when EV_EOF is set; zero means the peer
// shut down cleanly. Err copies that errno, or the kevent data when the event
// is EV_ERROR and fflags is zero.
type PeerClose struct {
	Err    error
	Events uint32
	Fflags uint32
}

// String formats the notification for logs.
func (c PeerClose) String() string {
	s := "events=" + formatEvents(c.Events, eventBits)
	if c.Fflags != 0 {
		s += " fflags=" + strconv.FormatUint(uint64(c.Fflags), 10)
	}
	if c.Err != nil {
		s += " err=" + c.Err.Error()
	}
	return s
}

type eventBit struct {
	mask uint32
	name string
}

func formatEvents(mask uint32, bits []eventBit) string {
	if mask == 0 {
		return "0"
	}
	var b strings.Builder
	for _, bit := range bits {
		if bit.mask == 0 || mask&bit.mask == 0 {
			continue
		}
		if b.Len() != 0 {
			b.WriteByte('|')
		}
		b.WriteString(bit.name)
		mask &^= bit.mask
	}
	if mask != 0 {
		if b.Len() != 0 {
			b.WriteByte('|')
		}
		fmt.Fprintf(&b, "%#x", mask)
	}
	return b.String()
}
