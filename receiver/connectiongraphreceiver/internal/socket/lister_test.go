// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build linux || windows

package socket

import (
	"context"
	"net"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDefaultListerRealSockets opens a real listener and connection in this
// process and checks that both ends are listed with this PID.
func TestDefaultListerRealSockets(t *testing.T) {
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

	snap, err := NewDefaultLister(ListerOptions{AllNetworkNamespaces: true}).List(context.Background())
	require.NoError(t, err)

	pid := int32(os.Getpid())
	lport := uint16(ln.Addr().(*net.TCPAddr).Port)
	cport := uint16(client.LocalAddr().(*net.TCPAddr).Port)
	var sawListen, sawClient, sawServer bool
	for _, s := range snap.Sockets {
		if s.PID != pid || s.Transport != TransportTCP {
			continue
		}
		if s.NetNS != HostNetNS {
			t.Errorf("own socket reported in namespace %d", s.NetNS)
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
