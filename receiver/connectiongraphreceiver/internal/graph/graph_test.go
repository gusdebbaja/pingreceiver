// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package graph

import (
	"context"
	"flag"
	"net/netip"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/golden"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/pdatatest/plogtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"

	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/process"
	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/socket"
)

var update = flag.Bool("update", false, "rewrite golden files")

func collect(g *Graph, now time.Time, ss []socket.Socket) (plog.Logs, Stats) {
	return collectSnapshot(g, now, socket.Snapshot{Sockets: ss})
}

// collectSnapshot groups records by workload the way the receiver does: the
// host's resource first, then one resource per workload in order of first use.
func collectSnapshot(g *Graph, now time.Time, snap socket.Snapshot) (plog.Logs, Stats) {
	logs := plog.NewLogs()
	slices := map[Workload]plog.LogRecordSlice{}
	sink := func(w Workload) plog.LogRecordSlice {
		if s, ok := slices[w]; ok {
			return s
		}
		rl := logs.ResourceLogs().AppendEmpty()
		attrs := rl.Resource().Attributes()
		attrs.PutStr("host.id", "host-a")
		putNonEmpty(attrs, attrContainerID, w.ContainerID)
		putNonEmpty(attrs, attrK8sPodUID, w.PodUID)
		putNonEmpty(attrs, AttrK8sPodIP, w.PodIP)
		s := rl.ScopeLogs().AppendEmpty().LogRecords()
		slices[w] = s
		return s
	}
	sink(Workload{})
	st := g.Collect(context.Background(), now, snap, sink)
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

// Two pods on a Kubernetes node, each in its own network namespace, next to
// a host process.
var (
	podAUID = "0d1e2f3a-4b5c-6d7e-8f90-a1b2c3d4e5f6"
	podBUID = "9a8b7c6d-5e4f-3a2b-1c0d-f9e8d7c6b5a4"
	web     = process.Info{PID: 500, CreationTime: t0.Add(-time.Hour), ExeName: "web", ExePath: "/app/web", Owner: "root", ServiceName: "web", ServiceNameSource: process.SourceExe, ContainerID: strings.Repeat("a", 64), PodUID: podAUID}
	worker  = process.Info{PID: 600, CreationTime: t0.Add(-time.Hour), ExeName: "worker", ExePath: "/app/worker", Owner: "1000", ServiceName: "worker", ServiceNameSource: process.SourceExe, ContainerID: strings.Repeat("b", 64), PodUID: podBUID}
)

func nodeSnapshot() socket.Snapshot {
	inNS := func(ns uint64, ss ...socket.Socket) []socket.Socket {
		for i := range ss {
			ss[i].NetNS = ns
		}
		return ss
	}
	var ss []socket.Socket
	ss = append(ss,
		// postgres on the host listens on 5432 ...
		listen("0.0.0.0:5432", 100),
		est("10.0.0.5:5432", "10.42.0.11:40500", 100),
	)
	ss = append(ss, inNS(2,
		// ... and so does pod A, in its own namespace, which must not
		// collide with the host's listener.
		listen("0.0.0.0:5432", 500),
		listen("0.0.0.0:8080", 500),
		// a pod-local admin port, which must not become an endpoint
		// (every pod has its own 127.0.0.1).
		listen("127.0.0.1:9000", 500),
		est("10.42.0.10:8080", "10.42.0.11:40100", 500),
	)...)
	ss = append(ss, inNS(3,
		// pod B calls pod A on the same node ...
		est("10.42.0.11:40100", "10.42.0.10:8080", 600),
		// ... the host's postgres through the node address ...
		est("10.42.0.11:40500", "10.0.0.5:5432", 600),
		// ... a Service ClusterIP, which no namespace owns ...
		est("10.42.0.11:40600", "10.43.0.10:53", 600),
		// ... and an external database.
		est("10.42.0.11:40700", "10.0.0.9:5432", 600),
	)...)
	return socket.Snapshot{
		Sockets: ss,
		Namespaces: map[uint64]socket.Namespace{
			2: {Addrs: []netip.Addr{netip.MustParseAddr("127.0.0.1"), netip.MustParseAddr("10.42.0.10"), netip.MustParseAddr("fe80::1")}},
			3: {Addrs: []netip.Addr{netip.MustParseAddr("127.0.0.1"), netip.MustParseAddr("10.42.0.11")}},
		},
	}
}

func TestPodNamespaces(t *testing.T) {
	res := referenceResolver()
	res[500], res[600] = web, worker
	g := New(defaultOptions(), res, referenceAddrs(), zap.NewNop())
	logs, st := collectSnapshot(g, t0, nodeSnapshot())
	assertGolden(t, "pod_namespaces", logs)
	assert.Equal(t, 2, st.Namespaces)

	owners := map[string]int32{}
	for k, ep := range g.endpoints {
		owners[netip.AddrPortFrom(k.addr, k.port).String()] = ep.owner.pid
	}
	assert.Equal(t, map[string]int32{
		"10.0.0.5:5432":   100,
		"127.0.0.1:5432":  100,
		"10.42.0.10:5432": 500,
		"10.42.0.10:8080": 500,
	}, owners)

	type got struct {
		dir        direction
		pid, peer  int32
		server     string
		clientAddr string
	}
	var edges []got
	for k, e := range g.edges {
		edges = append(edges, got{k.dir, k.proc.pid, k.peer.pid, netip.AddrPortFrom(k.serverAddr, k.serverPort).String(), e.clientAddr.String()})
	}
	assert.ElementsMatch(t, []got{
		{dirInbound, 100, 600, "10.0.0.5:5432", "10.42.0.11"},
		{dirInbound, 500, 600, "10.42.0.10:8080", "10.42.0.11"},
		{dirOutbound, 600, 500, "10.42.0.10:8080", "10.42.0.11"},
		{dirOutbound, 600, 100, "10.0.0.5:5432", "10.42.0.11"},
		{dirOutbound, 600, 0, "10.43.0.10:53", "10.42.0.11"},
		{dirOutbound, 600, 0, "10.0.0.9:5432", "10.42.0.11"},
	}, edges)

	// Pod records sit in their own resource, which k8sattributes can
	// associate on k8s.pod.uid or k8s.pod.ip.
	rls := logs.ResourceLogs()
	require.Equal(t, 3, rls.Len())
	for i := 1; i < rls.Len(); i++ {
		attrs := rls.At(i).Resource().Attributes()
		uid, ok := attrs.Get(attrK8sPodUID)
		require.True(t, ok)
		ip, _ := attrs.Get(AttrK8sPodIP)
		switch uid.Str() {
		case podAUID:
			assert.Equal(t, "10.42.0.10", ip.Str())
		case podBUID:
			assert.Equal(t, "10.42.0.11", ip.Str())
		default:
			t.Errorf("unexpected pod %q", uid.Str())
		}
	}
}

func TestPrimaryAddr(t *testing.T) {
	set := func(s ...string) map[netip.Addr]struct{} {
		m := map[netip.Addr]struct{}{}
		for _, a := range s {
			m[netip.MustParseAddr(a)] = struct{}{}
		}
		return m
	}
	assert.Equal(t, "10.42.0.10", primaryAddr(set("127.0.0.1", "fd00::10", "10.42.0.10", "10.42.0.12", "fe80::1")).String())
	assert.Equal(t, "fd00::10", primaryAddr(set("::1", "fd00::10", "fe80::1")).String())
	assert.False(t, primaryAddr(set("127.0.0.1")).IsValid())
}
