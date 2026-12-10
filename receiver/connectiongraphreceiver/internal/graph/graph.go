// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Package graph turns socket snapshots into a stable set of dependency edges,
// listener endpoints and process entities, and reports changes to them as
// entity events and network.dependency events.
package graph // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/graph"

import (
	"context"
	"net/netip"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"

	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/process"
	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/socket"
)

// Options configures a Graph.
type Options struct {
	HostID          string
	NetworkScopeID  string
	IncludeLoopback bool
	// ExcludePorts drops edges and listeners whose server port is listed.
	ExcludePorts []uint16
	// ExcludeProcesses drops sockets owned by these executable names
	// (case-insensitive, a Windows ".exe" suffix is ignored).
	ExcludeProcesses []string
	// ExcludePIDs drops sockets owned by these PIDs (the collector itself).
	ExcludePIDs    []int32
	EdgeTTL        time.Duration
	ReportInterval time.Duration
	MaxEdges       int
	EphemeralRange socket.PortRange
	EntityEvents   bool
	EdgeEvents     bool
}

// HostAddrsFunc returns the IP addresses of the host's interfaces.
type HostAddrsFunc func() ([]netip.Addr, error)

// Workload says where a record's process runs. The zero value is the host
// itself. Records are grouped into one resource per workload, so that
// processors keyed on resource attributes (k8sattributes associates on
// k8s.pod.uid, k8s.pod.ip or container.id) can enrich them.
type Workload struct {
	ContainerID string
	PodUID      string
	// PodIP is the pod's primary address, set for pods with their own
	// network namespace.
	PodIP string
}

// Sink returns the record slice that events for w are appended to.
type Sink func(w Workload) plog.LogRecordSlice

// Graph holds the aggregated state between collection cycles. It is not safe
// for concurrent use.
type Graph struct {
	opts         Options
	resolver     process.Resolver
	hostAddrs    HostAddrsFunc
	logger       *zap.Logger
	excludePorts map[uint16]struct{}
	excludeProcs map[string]struct{}
	excludePIDs  map[int32]struct{}

	edges      map[edgeKey]*edge
	procs      map[procKey]*procState
	endpoints  map[endpointKey]*endpointState
	lastReport time.Time
}

// Stats describes one collection cycle.
type Stats struct {
	Sockets       int
	Listeners     int
	Edges         int
	DroppedEdges  int
	ResolveErrors int
	// Unattributed counts listening or connected sockets with no owning
	// process, usually a sign of missing privileges.
	Unattributed int
	// Namespaces counts the network namespaces read besides the host's.
	Namespaces int
}

// New returns an empty Graph.
func New(opts Options, resolver process.Resolver, hostAddrs HostAddrsFunc, logger *zap.Logger) *Graph {
	g := &Graph{
		opts:         opts,
		resolver:     resolver,
		hostAddrs:    hostAddrs,
		logger:       logger,
		excludePorts: map[uint16]struct{}{},
		excludeProcs: map[string]struct{}{},
		excludePIDs:  map[int32]struct{}{},
		edges:        map[edgeKey]*edge{},
		procs:        map[procKey]*procState{},
		endpoints:    map[endpointKey]*endpointState{},
	}
	for _, p := range opts.ExcludePorts {
		g.excludePorts[p] = struct{}{}
	}
	for _, p := range opts.ExcludeProcesses {
		g.excludeProcs[normalizeExe(p)] = struct{}{}
	}
	for _, p := range opts.ExcludePIDs {
		g.excludePIDs[p] = struct{}{}
	}
	return g
}

func normalizeExe(name string) string {
	return strings.ToLower(process.ExeServiceName(name))
}

type direction string

const (
	dirInbound  direction = "inbound"
	dirOutbound direction = "outbound"
)

// procKey identifies a process across PID reuse. created is Unix milliseconds,
// 0 when the creation time could not be read.
type procKey struct {
	pid     int32
	created int64
}

// edgeKey is the aggregation key of an edge. The client's ephemeral port is
// never part of it. clientAddr is only set for inbound edges; for outbound
// edges the client is this host and its last seen address is kept on the edge.
type edgeKey struct {
	dir        direction
	proc       procKey
	transport  socket.Transport
	serverAddr netip.Addr
	serverPort uint16
	clientAddr netip.Addr
	// peer is the process at the other end when both ends are on this host.
	peer procKey
	// netns is only set for unattributed sockets; a process key already
	// tells namespaces apart.
	netns uint64
}

type edge struct {
	key        edgeKey
	workload   Workload
	info       process.Info
	peerInfo   process.Info
	clientAddr netip.Addr
	current    int
	pending    int
	firstSeen  time.Time
	lastSeen   time.Time
}

type endpointKey struct {
	transport socket.Transport
	addr      netip.Addr
	port      uint16
}

type endpointState struct {
	key      endpointKey
	owner    procKey
	bind     string
	workload Workload
}

type procState struct {
	key      procKey
	workload Workload
	info     process.Info
	rels     []relationship
	sig      string
}

type relationship struct {
	typ      string
	endpoint endpointKey // zero for runs_on
}

type listenerKey struct {
	netns     uint64
	transport socket.Transport
	addr      netip.Addr // unspecified for a wildcard bind
	port      uint16
}

type listener struct {
	key   listenerKey
	owner procKey
}

// cycle is the per-snapshot working state.
type cycle struct {
	now       time.Time
	infos     map[int32]process.Info
	listeners map[listenerKey]listener
	// local maps a connected socket's local (netns, transport, addr, port)
	// to its owning PID, to find the peer process of a same-host connection.
	local map[listenerKey]int32
	// nsAddrs holds each network namespace's own addresses; HostNetNS has
	// the host's interface addresses.
	nsAddrs map[uint64]map[netip.Addr]struct{}
	// addrNS maps a non-loopback address to the one namespace on this host
	// that owns it, to resolve the peer of a connection between two
	// namespaces (pod to pod on the same node, pod to host).
	addrNS map[netip.Addr]uint64
	// pidNS is the namespace each process's sockets were seen in.
	pidNS map[int32]uint64
}

// Collect folds one socket snapshot into the graph and appends the resulting
// events to the slices sink returns.
func (g *Graph) Collect(ctx context.Context, now time.Time, snap socket.Snapshot, sink Sink) Stats {
	sockets := snap.Sockets
	st := Stats{Sockets: len(sockets), Namespaces: len(snap.Namespaces)}
	c := &cycle{
		now:       now,
		infos:     map[int32]process.Info{},
		listeners: map[listenerKey]listener{},
		local:     map[listenerKey]int32{},
		nsAddrs:   map[uint64]map[netip.Addr]struct{}{},
		addrNS:    map[netip.Addr]uint64{},
		pidNS:     map[int32]uint64{},
	}
	hostSet := map[netip.Addr]struct{}{}
	if addrs, err := g.hostAddrs(); err == nil {
		for _, a := range addrs {
			hostSet[socket.NormalizeAddr(a)] = struct{}{}
		}
	} else {
		g.logger.Debug("cannot list host addresses", zap.Error(err))
	}
	c.nsAddrs[socket.HostNetNS] = hostSet
	for ns, n := range snap.Namespaces {
		set := map[netip.Addr]struct{}{}
		for _, a := range n.Addrs {
			set[socket.NormalizeAddr(a)] = struct{}{}
		}
		c.nsAddrs[ns] = set
	}
	ambiguous := map[netip.Addr]struct{}{}
	for ns, set := range c.nsAddrs {
		for a := range set {
			if a.IsLoopback() || a.IsLinkLocalUnicast() {
				continue
			}
			if other, ok := c.addrNS[a]; ok && other != ns {
				ambiguous[a] = struct{}{}
			}
			c.addrNS[a] = ns
		}
	}
	for a := range ambiguous {
		delete(c.addrNS, a)
	}

	// Resolve every owning process once per cycle.
	for _, s := range sockets {
		if s.PID == 0 {
			if s.State == socket.StateListen || s.State == socket.StateEstablished {
				st.Unattributed++
			}
			continue
		}
		if _, ok := c.pidNS[s.PID]; !ok || s.NetNS != socket.HostNetNS {
			c.pidNS[s.PID] = s.NetNS
		}
		if _, ok := c.infos[s.PID]; ok {
			continue
		}
		info, err := g.resolver.Resolve(ctx, s.PID)
		if err != nil {
			st.ResolveErrors++
			info = process.Info{PID: s.PID}
		}
		c.infos[s.PID] = info
	}

	// Pass 1: listener table and local socket index.
	for _, s := range sockets {
		if g.isListener(s) {
			k := listenerKey{s.NetNS, s.Transport, s.LocalAddr, s.LocalPort}
			c.listeners[k] = listener{key: k, owner: g.procKeyOf(c, s.PID)}
			continue
		}
		if s.Transport == socket.TransportTCP && s.PID != 0 {
			c.local[listenerKey{s.NetNS, s.Transport, s.LocalAddr, s.LocalPort}] = s.PID
		}
	}
	st.Listeners = len(c.listeners)

	// Pass 2: classify connections and aggregate them by edge key.
	seen := map[edgeKey]*edge{}
	for _, s := range sockets {
		if s.Transport != socket.TransportTCP || (s.State != socket.StateEstablished && s.State != socket.StateSynSent) {
			continue
		}
		if !s.RemoteAddr.IsValid() || s.RemoteAddr.IsUnspecified() || s.RemotePort == 0 {
			continue
		}
		if g.excludedPID(c, s.PID) {
			continue
		}
		// sameHost means inside one network namespace: the same machine for
		// host processes, the same pod for pod processes.
		sameHost := c.isLocalAddr(s.NetNS, s.RemoteAddr)
		if sameHost && !g.opts.IncludeLoopback {
			continue
		}
		// The peer's namespace: this one, or another namespace on this host
		// that owns the remote address (a pod on the same node).
		peerNS, peerHere := s.NetNS, sameHost
		if !sameHost {
			peerNS, peerHere = c.addrNS[s.RemoteAddr]
		}
		k := edgeKey{transport: s.Transport, proc: g.procKeyOf(c, s.PID)}
		if s.PID == 0 {
			k.netns = s.NetNS
		}
		var peerPID int32
		if _, ok := c.matchListener(s.NetNS, s.Transport, s.LocalAddr, s.LocalPort); ok || g.looksInbound(s) {
			k.dir = dirInbound
			k.serverAddr, k.serverPort, k.clientAddr = s.LocalAddr, s.LocalPort, s.RemoteAddr
			if peerHere {
				peerPID = c.local[listenerKey{peerNS, s.Transport, s.RemoteAddr, s.RemotePort}]
			}
		} else {
			k.dir = dirOutbound
			k.serverAddr, k.serverPort = s.RemoteAddr, s.RemotePort
			if peerHere {
				if l, ok := c.matchListener(peerNS, s.Transport, s.RemoteAddr, s.RemotePort); ok {
					peerPID = l.owner.pid
				} else {
					peerPID = c.local[listenerKey{peerNS, s.Transport, s.RemoteAddr, s.RemotePort}]
				}
			}
		}
		if _, ok := g.excludePorts[k.serverPort]; ok {
			continue
		}
		if peerPID != 0 {
			k.peer = g.procKeyOf(c, peerPID)
		}
		e := seen[k]
		if e == nil {
			e = &edge{key: k, workload: c.workloadOf(s.PID), info: c.infos[s.PID], peerInfo: c.infos[peerPID]}
			seen[k] = e
		}
		if s.State == socket.StateEstablished {
			e.current++
		} else {
			e.pending++
		}
		if k.dir == dirOutbound {
			e.clientAddr = s.LocalAddr
		} else {
			e.clientAddr = s.RemoteAddr
		}
	}

	ev := &events{}
	g.mergeEdges(now, seen, ev, &st)
	g.updateEndpoints(c, ev)
	g.updateProcesses(c, ev)

	if g.lastReport.IsZero() || now.Sub(g.lastReport) >= g.opts.ReportInterval {
		g.lastReport = now
		ev.heartbeat(g)
	}
	st.Edges = len(g.edges)
	ev.emit(g, now, sink)
	return st
}

// workloadOf says where pid runs, from its cgroup (container and pod) and
// from the namespace its sockets live in (pod IP).
func (c *cycle) workloadOf(pid int32) Workload {
	if pid == 0 {
		return Workload{}
	}
	info := c.infos[pid]
	w := Workload{ContainerID: info.ContainerID, PodUID: info.PodUID}
	if ns := c.pidNS[pid]; ns != socket.HostNetNS && w.PodUID != "" {
		if a := primaryAddr(c.nsAddrs[ns]); a.IsValid() {
			w.PodIP = a.String()
		}
	}
	return w
}

// primaryAddr picks a namespace's main address: the lowest global IPv4
// address, else the lowest global IPv6 address.
func primaryAddr(set map[netip.Addr]struct{}) netip.Addr {
	var best netip.Addr
	for a := range set {
		if a.IsLoopback() || a.IsLinkLocalUnicast() || a.IsMulticast() || a.IsUnspecified() {
			continue
		}
		switch {
		case !best.IsValid(),
			a.Is4() && !best.Is4(),
			a.Is4() == best.Is4() && a.Less(best):
			best = a
		}
	}
	return best
}

func (g *Graph) isListener(s socket.Socket) bool {
	switch s.Transport {
	case socket.TransportTCP:
		return s.State == socket.StateListen
	case socket.TransportUDP:
		// A bound, unconnected UDP socket on a non-ephemeral port. Unconnected
		// client sockets (e.g. resolver queries) sit on ephemeral ports.
		return s.State == socket.StateNone && s.LocalPort != 0 &&
			(!s.RemoteAddr.IsValid() || s.RemoteAddr.IsUnspecified()) &&
			!g.opts.EphemeralRange.Contains(s.LocalPort)
	}
	return false
}

// looksInbound is the tie-breaker for a connection that matches no listener,
// e.g. a listener that closed while its accepted connection lives on: the
// side whose port is in the ephemeral range is the client.
func (g *Graph) looksInbound(s socket.Socket) bool {
	r := g.opts.EphemeralRange
	return !r.Contains(s.LocalPort) && r.Contains(s.RemotePort)
}

func (g *Graph) procKeyOf(c *cycle, pid int32) procKey {
	if pid == 0 {
		return procKey{}
	}
	info := c.infos[pid]
	k := procKey{pid: pid}
	if !info.CreationTime.IsZero() {
		k.created = info.CreationTime.UnixMilli()
	}
	return k
}

func (g *Graph) excludedPID(c *cycle, pid int32) bool {
	if pid == 0 {
		return false
	}
	if _, ok := g.excludePIDs[pid]; ok {
		return true
	}
	if len(g.excludeProcs) == 0 {
		return false
	}
	_, ok := g.excludeProcs[normalizeExe(c.infos[pid].ExeName)]
	return ok
}

func (c *cycle) isLocalAddr(ns uint64, a netip.Addr) bool {
	if a.IsLoopback() {
		return true
	}
	_, ok := c.nsAddrs[ns][a]
	return ok
}

// matchListener finds the listener accepting connections on addr:port, by
// exact address first and then by a wildcard bind of either family (a
// dual-stack "::" listener also accepts IPv4).
func (c *cycle) matchListener(ns uint64, t socket.Transport, addr netip.Addr, port uint16) (listener, bool) {
	if l, ok := c.listeners[listenerKey{ns, t, addr, port}]; ok {
		return l, true
	}
	if l, ok := c.listeners[listenerKey{ns, t, netip.IPv4Unspecified(), port}]; ok && addr.Is4() {
		return l, true
	}
	if l, ok := c.listeners[listenerKey{ns, t, netip.IPv6Unspecified(), port}]; ok {
		return l, true
	}
	return listener{}, false
}

func (g *Graph) mergeEdges(now time.Time, seen map[edgeKey]*edge, ev *events, st *Stats) {
	for k, cur := range seen {
		if e, ok := g.edges[k]; ok {
			e.current, e.pending = cur.current, cur.pending
			e.info, e.peerInfo, e.clientAddr, e.workload = cur.info, cur.peerInfo, cur.clientAddr, cur.workload
			e.lastSeen = now
			continue
		}
		if g.opts.MaxEdges > 0 && len(g.edges) >= g.opts.MaxEdges {
			st.DroppedEdges++
			continue
		}
		cur.firstSeen, cur.lastSeen = now, now
		g.edges[k] = cur
		ev.edges = append(ev.edges, cur)
	}
	if st.DroppedEdges > 0 {
		g.logger.Warn("max_edges reached, new edges dropped",
			zap.Int("max_edges", g.opts.MaxEdges), zap.Int("dropped", st.DroppedEdges))
	}
	for k, e := range g.edges {
		if _, ok := seen[k]; ok {
			continue
		}
		e.current, e.pending = 0, 0
		if now.Sub(e.lastSeen) >= g.opts.EdgeTTL {
			delete(g.edges, k)
			ev.closed = append(ev.closed, e)
		}
	}
}

// updateEndpoints keeps one network.endpoint entity per address a listener
// accepts on, with wildcard binds expanded to the host's addresses.
func (g *Graph) updateEndpoints(c *cycle, ev *events) {
	current := map[endpointKey]*endpointState{}
	for _, l := range c.listeners {
		if l.owner.pid != 0 && g.excludedPID(c, l.owner.pid) {
			continue
		}
		if _, ok := g.excludePorts[l.key.port]; ok {
			continue
		}
		for _, ep := range g.expandListener(c, l) {
			current[ep.key] = ep
		}
	}
	for k, ep := range current {
		old, ok := g.endpoints[k]
		if !ok || old.owner != ep.owner || old.bind != ep.bind || old.workload != ep.workload {
			ev.endpoints = append(ev.endpoints, ep)
		}
		g.endpoints[k] = ep
	}
	for k, ep := range g.endpoints {
		if _, ok := current[k]; !ok {
			delete(g.endpoints, k)
			ev.endpointDeletes = append(ev.endpointDeletes, ep)
		}
	}
}

func (g *Graph) expandListener(c *cycle, l listener) []*endpointState {
	keep := func(a netip.Addr) bool {
		if a.IsLinkLocalUnicast() || a.IsMulticast() {
			return false
		}
		if a.IsLoopback() {
			// A loopback endpoint's ID carries no host or pod, so only the
			// host's own may be reported; every pod has its own 127.0.0.1.
			return g.opts.IncludeLoopback && l.key.netns == socket.HostNetNS
		}
		return true
	}
	w := c.workloadOf(l.owner.pid)
	if !l.key.addr.IsUnspecified() {
		if !keep(l.key.addr) {
			return nil
		}
		return []*endpointState{{
			key:   endpointKey{l.key.transport, l.key.addr, l.key.port},
			owner: l.owner, bind: bindSpecific, workload: w,
		}}
	}
	var out []*endpointState
	for a := range c.nsAddrs[l.key.netns] {
		// An IPv4 wildcard only covers IPv4; an IPv6 wildcard is assumed to be
		// dual-stack (the Linux default) and covers both families.
		if l.key.addr.Is4() && !a.Is4() {
			continue
		}
		if !keep(a) {
			continue
		}
		out = append(out, &endpointState{
			key:   endpointKey{l.key.transport, a, l.key.port},
			owner: l.owner, bind: bindWildcard, workload: w,
		})
	}
	return out
}

// updateProcesses recomputes each process's relationship set and records a
// state event when it changed, or a delete event when the process no longer
// has any listens_on or connects_to relationship.
func (g *Graph) updateProcesses(c *cycle, ev *events) {
	rels := map[procKey]map[relationship]struct{}{}
	infos := map[procKey]process.Info{}
	workloads := map[procKey]Workload{}
	add := func(pk procKey, info process.Info, w Workload, r relationship) {
		if pk.pid == 0 {
			return
		}
		if rels[pk] == nil {
			rels[pk] = map[relationship]struct{}{}
			infos[pk] = info
			workloads[pk] = w
		}
		rels[pk][r] = struct{}{}
	}
	for _, ep := range g.endpoints {
		add(ep.owner, c.infos[ep.owner.pid], ep.workload, relationship{typ: relListensOn, endpoint: ep.key})
	}
	for _, e := range g.edges {
		if e.key.dir != dirOutbound {
			continue
		}
		ek := endpointKey{e.key.transport, e.key.serverAddr, e.key.serverPort}
		add(e.key.proc, e.info, e.workload, relationship{typ: relConnectsTo, endpoint: ek})
	}

	for pk, set := range rels {
		list := make([]relationship, 0, len(set)+1)
		list = append(list, relationship{typ: relRunsOn})
		for r := range set {
			list = append(list, r)
		}
		sortRelationships(list)
		sig := relSignature(list)
		ps, ok := g.procs[pk]
		if !ok {
			ps = &procState{key: pk}
			g.procs[pk] = ps
		}
		if info, fresh := c.infos[pk.pid]; fresh && g.procKeyOf(c, pk.pid) == pk {
			ps.info = info
		} else if !ok {
			ps.info = infos[pk]
		}
		w := workloads[pk]
		if !ok || ps.sig != sig || ps.workload != w {
			ps.workload = w
			ps.rels, ps.sig = list, sig
			ev.procs = append(ev.procs, ps)
		}
	}
	for pk, ps := range g.procs {
		if _, ok := rels[pk]; !ok {
			delete(g.procs, pk)
			ev.procDeletes = append(ev.procDeletes, ps)
		}
	}
}
