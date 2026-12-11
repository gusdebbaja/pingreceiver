// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package connectiongraphreceiver

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/receiver/receivertest"

	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/metadata"
	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/process"
	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/socket"
)

type fakeLister struct {
	mu      sync.Mutex
	sockets []socket.Socket
	err     error
	calls   int
}

func (f *fakeLister) List(context.Context) (socket.Snapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return socket.Snapshot{Sockets: f.sockets}, f.err
}

type fakeResolver map[int32]process.Info

func (f fakeResolver) Resolve(_ context.Context, pid int32) (process.Info, error) {
	if i, ok := f[pid]; ok {
		return i, nil
	}
	return process.Info{}, errors.New("gone")
}

func fakeDeps(l socket.Lister) deps {
	now := time.Date(2026, 12, 1, 3, 0, 0, 0, time.UTC)
	return deps{
		lister: l,
		resolver: fakeResolver{
			7: {PID: 7, CreationTime: now.Add(-time.Hour), ExeName: "app"},
			9: {PID: 9, CreationTime: now.Add(-time.Hour), ExeName: "self"},
		},
		hostAddrs: func() ([]netip.Addr, error) { return []netip.Addr{netip.MustParseAddr("10.0.0.5")}, nil },
		hostID:    func(context.Context) (string, error) { return "machine-1", nil },
		hostName:  func() (string, error) { return "app01", nil },
		ephemeral: func() socket.PortRange { return socket.IANADynamicRange },
		now:       func() time.Time { return now },
		selfPID:   9,
	}
}

func conn(local, remote string, pid int32) socket.Socket {
	l, r := netip.MustParseAddrPort(local), netip.MustParseAddrPort(remote)
	return socket.Socket{
		Transport: socket.TransportTCP, State: socket.StateEstablished,
		LocalAddr: l.Addr(), LocalPort: l.Port(), RemoteAddr: r.Addr(), RemotePort: r.Port(), PID: pid,
	}
}

func TestReceiverEmitsOnStart(t *testing.T) {
	lister := &fakeLister{sockets: []socket.Socket{
		conn("10.0.0.5:50000", "10.0.0.9:5432", 7),
		conn("10.0.0.5:50001", "10.0.0.8:4317", 9), // the collector itself
		conn("10.0.0.5:50002", "10.0.0.7:443", 0),  // no owner: warns once
	}}
	sink := new(consumertest.LogsSink)
	cfg := createDefaultConfig().(*Config)
	cfg.CollectionInterval = 10 * time.Millisecond
	r, err := newReceiver(receivertest.NewNopSettings(metadata.Type), cfg, sink, fakeDeps(lister))
	require.NoError(t, err)
	require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))
	defer func() { require.NoError(t, r.Shutdown(context.Background())) }()

	require.Eventually(t, func() bool { return sink.LogRecordCount() > 0 }, 5*time.Second, 5*time.Millisecond)
	logs := sink.AllLogs()[0]
	res := logs.ResourceLogs().At(0).Resource().Attributes()
	id, _ := res.Get("host.id")
	name, _ := res.Get("host.name")
	assert.Equal(t, "machine-1", id.Str())
	assert.Equal(t, "app01", name.Str())
	assert.Equal(t, metadata.ScopeName, logs.ResourceLogs().At(0).ScopeLogs().At(0).Scope().Name())
	// One process entity and two edges; the collector's own socket is excluded.
	assert.Equal(t, 3, logs.LogRecordCount())

	// Further cycles with no change emit nothing.
	require.Eventually(t, func() bool {
		lister.mu.Lock()
		defer lister.mu.Unlock()
		return lister.calls >= 3
	}, 5*time.Second, 5*time.Millisecond)
	assert.Len(t, sink.AllLogs(), 1)
}

func TestReceiverHostIDFallbackAndOverride(t *testing.T) {
	d := fakeDeps(&fakeLister{})
	d.hostID = func(context.Context) (string, error) { return "", errors.New("no machine id") }
	r, err := newReceiver(receivertest.NewNopSettings(metadata.Type), createDefaultConfig().(*Config), consumertest.NewNop(), d)
	require.NoError(t, err)
	require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))
	require.NoError(t, r.Shutdown(context.Background()))
	assert.Equal(t, "app01", r.hostID)

	cfg := createDefaultConfig().(*Config)
	cfg.HostID = "i-override"
	cfg.EphemeralPortRange = "1024-2048"
	r, err = newReceiver(receivertest.NewNopSettings(metadata.Type), cfg, consumertest.NewNop(), fakeDeps(&fakeLister{}))
	require.NoError(t, err)
	require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))
	require.NoError(t, r.Shutdown(context.Background()))
	assert.Equal(t, "i-override", r.hostID)
}

func TestReceiverListErrorAndConsumerError(t *testing.T) {
	lister := &fakeLister{err: errors.New("permission denied")}
	r, err := newReceiver(receivertest.NewNopSettings(metadata.Type), createDefaultConfig().(*Config), consumertest.NewErr(errors.New("down")), fakeDeps(lister))
	require.NoError(t, err)
	require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))
	require.NoError(t, r.Shutdown(context.Background()))

	// A list error emits nothing; a consumer error is logged, not fatal.
	lister.err = nil
	lister.sockets = []socket.Socket{conn("10.0.0.5:50000", "10.0.0.9:5432", 7)}
	r.collect(context.Background())
}

func TestInterfaceAddrs(t *testing.T) {
	addrs, err := interfaceAddrs()
	require.NoError(t, err)
	assert.NotEmpty(t, addrs)
}

func TestDefaultDeps(t *testing.T) {
	d := defaultDeps(createDefaultConfig().(*Config))
	assert.NotNil(t, d.lister)
	assert.NotNil(t, d.resolver)
	assert.NotZero(t, d.selfPID)
}

func TestMachineID(t *testing.T) {
	id, err := machineID(context.Background())
	require.NoError(t, err)
	if b, readErr := os.ReadFile("/etc/machine-id"); readErr == nil {
		assert.Equal(t, strings.TrimSpace(string(b)), id)
	}
}
