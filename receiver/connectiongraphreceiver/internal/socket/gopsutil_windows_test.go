// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build windows

package socket

import (
	"net/netip"
	"syscall"
	"testing"

	gnet "github.com/shirou/gopsutil/v4/net"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFromGopsutil(t *testing.T) {
	s, ok := fromGopsutil(gnet.ConnectionStat{
		Type: syscall.SOCK_STREAM, Status: "ESTABLISHED", Pid: 42,
		Laddr: gnet.Addr{IP: "::ffff:10.0.0.5", Port: 5432},
		Raddr: gnet.Addr{IP: "10.0.0.20", Port: 50001},
	})
	require.True(t, ok)
	assert.Equal(t, Socket{
		Transport: TransportTCP, State: StateEstablished, PID: 42,
		LocalAddr: netip.MustParseAddr("10.0.0.5"), LocalPort: 5432,
		RemoteAddr: netip.MustParseAddr("10.0.0.20"), RemotePort: 50001,
	}, s)

	s, ok = fromGopsutil(gnet.ConnectionStat{Type: syscall.SOCK_DGRAM, Laddr: gnet.Addr{IP: "0.0.0.0", Port: 53}})
	require.True(t, ok)
	assert.Equal(t, StateNone, s.State)
	assert.False(t, s.RemoteAddr.IsValid())

	_, ok = fromGopsutil(gnet.ConnectionStat{Type: syscall.SOCK_RAW})
	assert.False(t, ok)
	_, ok = fromGopsutil(gnet.ConnectionStat{Type: syscall.SOCK_STREAM, Laddr: gnet.Addr{IP: "nope"}})
	assert.False(t, ok)
}

func TestNormalizeState(t *testing.T) {
	assert.Equal(t, StateListen, normalizeState("LISTEN"))
	assert.Equal(t, StateSynSent, normalizeState("SYN_SENT"))
	assert.Equal(t, StateNone, normalizeState(""))
	assert.Equal(t, StateOther, normalizeState("TIME_WAIT"))
}
