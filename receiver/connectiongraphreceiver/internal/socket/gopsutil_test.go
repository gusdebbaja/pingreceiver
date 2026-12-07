// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build linux || windows

package socket

import (
	"context"
	"net"
	"net/netip"
	"os"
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

// TestGopsutilListerRealSockets opens a real listener and connection in this
// process and checks that both ends are listed with this PID.
func TestGopsutilListerRealSockets(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		accepted <- c
	}()
	client, err := net.Dial("tcp4", ln.Addr().String())
	require.NoError(t, err)
	defer client.Close()
	server := <-accepted
	defer server.Close()

	sockets, err := NewDefaultLister().List(context.Background())
	require.NoError(t, err)

	pid := int32(os.Getpid())
	lport := uint16(ln.Addr().(*net.TCPAddr).Port)
	cport := uint16(client.LocalAddr().(*net.TCPAddr).Port)
	var sawListen, sawClient, sawServer bool
	for _, s := range sockets {
		if s.PID != pid || s.Transport != TransportTCP {
			continue
		}
		switch {
		case s.State == StateListen && s.LocalPort == lport:
			sawListen = true
		case s.State == StateEstablished && s.LocalPort == cport && s.RemotePort == lport:
			sawClient = true
		case s.State == StateEstablished && s.LocalPort == lport && s.RemotePort == cport:
			sawServer = true
		}
	}
	assert.True(t, sawListen, "listener")
	assert.True(t, sawClient, "client side")
	assert.True(t, sawServer, "server side")
}
