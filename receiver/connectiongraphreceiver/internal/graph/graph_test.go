// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package graph

import (
	"context"
	"flag"
	"net/netip"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/golden"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/pdatatest/plogtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"

	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/socket"
)

var update = flag.Bool("update", false, "rewrite golden files")

func collect(g *Graph, now time.Time, ss []socket.Socket) (plog.Logs, Stats) {
	logs := plog.NewLogs()
	rl := logs.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("host.id", "host-a")
	recs := rl.ScopeLogs().AppendEmpty().LogRecords()
	st := g.Collect(context.Background(), now, ss, recs)
	return logs, st
}

func assertGolden(t *testing.T, name string, got plog.Logs) {
	t.Helper()
	path := filepath.Join("testdata", name+".yaml")
	if *update {
		require.NoError(t, golden.WriteLogs(t, path, got))
	}
	want, err := golden.ReadLogs(path)
	require.NoError(t, err)
	require.NoError(t, plogtest.CompareLogs(want, got))
}

func recordCount(l plog.Logs) int { return l.LogRecordCount() }

// TestReferenceHostLifecycle walks one host through first sight, a quiet
// cycle, a lost dependency expiring after edge_ttl, and a heartbeat.
func TestReferenceHostLifecycle(t *testing.T) {
	g := New(defaultOptions(), referenceResolver(), referenceAddrs(), zap.NewNop())
	snap := referenceSnapshot()

	// Cycle 1: everything is new.
	logs, st := collect(g, t0, snap)
	assertGolden(t, "cycle1_initial", logs)
	assert.Equal(t, Stats{Sockets: len(snap), Listeners: 3, Edges: 7, Unattributed: 1}, st)

	// Cycle 2: the pool shrank from three to two. Counts alone are not a
	// change, so nothing is emitted.
	snap2 := without(snap, func(s socket.Socket) bool { return s.LocalPort == 41002 })
	logs, _ = collect(g, t0.Add(30*time.Second), snap2)
	assert.Zero(t, recordCount(logs))

	// Cycle 3: java's remote database connections are gone, but the edge
	// is kept until edge_ttl has passed.
	snap3 := without(snap2, func(s socket.Socket) bool {
		return s.RemotePort == 5432 && s.RemoteAddr == netip.MustParseAddr("10.0.0.9")
	})
	logs, _ = collect(g, t0.Add(time.Minute), snap3)
	assert.Zero(t, recordCount(logs))

	// Cycle 4: edge_ttl after it was last seen, the edge closes and java's
	// relationship set changes.
	logs, _ = collect(g, t0.Add(30*time.Second+15*time.Minute), snap3)
	assertGolden(t, "cycle4_expired", logs)

	// Cycle 5: report_interval after the first report, a full heartbeat.
	logs, _ = collect(g, t0.Add(30*time.Minute), snap3)
	assertGolden(t, "cycle5_heartbeat", logs)
}

func TestPIDReuseStartsNewProcess(t *testing.T) {
	res := fakeResolver{200: java}
	g := New(defaultOptions(), res, referenceAddrs(), zap.NewNop())
	snap := []socket.Socket{est("10.0.0.5:41000", "10.0.0.9:5432", 200)}
	_, _ = collect(g, t0, snap)

	// The process restarts with the same PID.
	restarted := java
	restarted.CreationTime = t0.Add(10 * time.Second)
	res[200] = restarted
	logs, st := collect(g, t0.Add(30*time.Second), snap)
	assertGolden(t, "pid_reuse", logs)
	// The old process's edge lives on until its TTL; the new one is separate.
	assert.Equal(t, 2, st.Edges)
}

func TestIncludeLoopbackFalse(t *testing.T) {
	opts := defaultOptions()
	opts.IncludeLoopback = false
	g := New(opts, referenceResolver(), referenceAddrs(), zap.NewNop())
	_, st := collect(g, t0, referenceSnapshot())
	// The two same-host edges (one per side) are gone.
	assert.Equal(t, 5, st.Edges)
	for k := range g.endpoints {
		assert.False(t, k.addr.IsLoopback(), "loopback endpoint %v", k)
	}
}

func TestSameHostOwnAddressIsLocal(t *testing.T) {
	g := New(defaultOptions(), referenceResolver(), referenceAddrs(), zap.NewNop())
	// java connects to postgres through the host's own address.
	_, _ = collect(g, t0, []socket.Socket{
		listen("0.0.0.0:5432", 100),
		est("10.0.0.5:42000", "10.0.0.5:5432", 200),
		est("10.0.0.5:5432", "10.0.0.5:42000", 100),
	})
	require.Len(t, g.edges, 2)
	for k := range g.edges {
		switch k.dir {
		case dirOutbound:
			assert.Equal(t, int32(200), k.proc.pid)
			assert.Equal(t, int32(100), k.peer.pid)
		case dirInbound:
			assert.Equal(t, int32(100), k.proc.pid)
			assert.Equal(t, int32(200), k.peer.pid)
		}
	}
}

func TestMaxEdges(t *testing.T) {
	opts := defaultOptions()
	opts.MaxEdges = 2
	g := New(opts, referenceResolver(), referenceAddrs(), zap.NewNop())
	_, st := collect(g, t0, []socket.Socket{
		est("10.0.0.5:41000", "10.0.0.9:5432", 200),
		est("10.0.0.5:41001", "10.0.0.9:5433", 200),
		est("10.0.0.5:41002", "10.0.0.9:5434", 200),
	})
	assert.Equal(t, 2, st.Edges)
	assert.Equal(t, 1, st.DroppedEdges)
}

func TestDualStackListener(t *testing.T) {
	g := New(defaultOptions(), referenceResolver(), addrs("10.0.0.5", "2001:db8::5"), zap.NewNop())
	_, _ = collect(g, t0, []socket.Socket{
		listen("[::]:5432", 100),
		// An IPv4 client reaching the dual-stack listener shows up as an
		// IPv4-mapped address, which is unmapped on the way in.
		est("[::ffff:10.0.0.5]:5432", "[::ffff:10.0.0.20]:40001", 100),
		est("[2001:db8::5]:5432", "[2001:db8::20]:40002", 100),
	})
	assert.Len(t, g.endpoints, 2, "the wildcard expands to both families")
	for k := range g.edges {
		assert.Equal(t, dirInbound, k.dir)
	}
}

func TestOutputsCanBeDisabled(t *testing.T) {
	opts := defaultOptions()
	opts.EntityEvents = false
	g := New(opts, referenceResolver(), referenceAddrs(), zap.NewNop())
	logs, _ := collect(g, t0, referenceSnapshot())
	forEachRecord(logs, func(lr plog.LogRecord) {
		assert.Equal(t, eventDependency, lr.EventName())
	})

	opts = defaultOptions()
	opts.EdgeEvents = false
	g = New(opts, referenceResolver(), referenceAddrs(), zap.NewNop())
	logs, _ = collect(g, t0, referenceSnapshot())
	forEachRecord(logs, func(lr plog.LogRecord) {
		assert.Contains(t, []string{eventEntityState, eventEntityDelete}, lr.EventName())
	})
}

func TestListenerClosedDeletesEntities(t *testing.T) {
	g := New(defaultOptions(), referenceResolver(), referenceAddrs(), zap.NewNop())
	_, _ = collect(g, t0, []socket.Socket{listen("10.0.0.5:8080", 200)})
	logs, _ := collect(g, t0.Add(30*time.Second), nil)
	var names []string
	forEachRecord(logs, func(lr plog.LogRecord) {
		names = append(names, lr.EventName())
		typ, _ := lr.Attributes().Get(attrEntityType)
		reason, _ := lr.Attributes().Get(attrEntityDeleteReason)
		assert.Equal(t, deleteReasonExpired, reason.Str(), typ.Str())
	})
	assert.Equal(t, []string{eventEntityDelete, eventEntityDelete}, names)
}

func TestUnresolvableProcessKeepsPIDOnly(t *testing.T) {
	g := New(defaultOptions(), fakeResolver{}, referenceAddrs(), zap.NewNop())
	logs, st := collect(g, t0, []socket.Socket{est("10.0.0.5:41000", "10.0.0.9:5432", 4242)})
	assert.Equal(t, 1, st.ResolveErrors)
	forEachRecord(logs, func(lr plog.LogRecord) {
		if lr.EventName() != eventDependency {
			return
		}
		pid, ok := lr.Attributes().Get(attrProcessPID)
		require.True(t, ok)
		assert.Equal(t, int64(4242), pid.Int())
		_, ok = lr.Attributes().Get(attrProcessCreationTime)
		assert.False(t, ok)
	})
}

func TestHostAddrsErrorStillWorks(t *testing.T) {
	failing := func() ([]netip.Addr, error) { return nil, assert.AnError }
	g := New(defaultOptions(), referenceResolver(), failing, zap.NewNop())
	_, st := collect(g, t0, []socket.Socket{est("10.0.0.5:41000", "10.0.0.9:5432", 200)})
	assert.Equal(t, 1, st.Edges)
}

func forEachRecord(l plog.Logs, fn func(plog.LogRecord)) {
	for _, rl := range l.ResourceLogs().All() {
		for _, sl := range rl.ScopeLogs().All() {
			for _, lr := range sl.LogRecords().All() {
				fn(lr)
			}
		}
	}
}
