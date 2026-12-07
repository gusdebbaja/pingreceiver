// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build linux || windows

package connectiongraphreceiver

import (
	"context"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver/receivertest"

	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/metadata"
)

// TestIntegrationRealSockets runs the receiver with the real OS sources
// against a listener and a client opened in this process, and checks that
// both sides of the same-host edge are reported and joined.
func TestIntegrationRealSockets(t *testing.T) {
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
	port := int64(ln.Addr().(*net.TCPAddr).Port)

	cfg := createDefaultConfig().(*Config)
	cfg.CollectionInterval = time.Hour // one cycle, at start
	cfg.Exclude.Self = false           // this test process is the workload
	sink := new(consumertest.LogsSink)
	r, err := NewFactory().CreateLogs(context.Background(), receivertest.NewNopSettings(metadata.Type), cfg, sink)
	require.NoError(t, err)
	require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))
	defer func() { require.NoError(t, r.Shutdown(context.Background())) }()
	require.Eventually(t, func() bool { return sink.LogRecordCount() > 0 }, 30*time.Second, 50*time.Millisecond)

	pid := int64(os.Getpid())
	var inbound, outbound bool
	for _, l := range sink.AllLogs() {
		forEach(l, func(lr plog.LogRecord) {
			if lr.EventName() != "network.dependency" {
				return
			}
			a := lr.Attributes()
			if v, _ := a.Get("server.port"); v.Int() != port {
				return
			}
			p, _ := a.Get("process.pid")
			dir, _ := a.Get("network.dependency.direction")
			res, _ := a.Get("network.dependency.resolution")
			assert.Equal(t, pid, p.Int())
			assert.Equal(t, "resolved", res.Str())
			switch dir.Str() {
			case "inbound":
				inbound = true
				peer, _ := a.Get("client.process.pid")
				assert.Equal(t, pid, peer.Int())
			case "outbound":
				outbound = true
				peer, _ := a.Get("server.process.pid")
				assert.Equal(t, pid, peer.Int())
			}
		})
	}
	assert.True(t, inbound, "inbound edge")
	assert.True(t, outbound, "outbound edge")
}

func forEach(l plog.Logs, fn func(plog.LogRecord)) {
	for _, rl := range l.ResourceLogs().All() {
		for _, sl := range rl.ScopeLogs().All() {
			for _, lr := range sl.LogRecords().All() {
				fn(lr)
			}
		}
	}
}
