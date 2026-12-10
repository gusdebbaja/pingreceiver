// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package graph // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/graph"

import (
	"cmp"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

// events collects what one cycle has to report.
type events struct {
	endpoints       []*endpointState
	procs           []*procState
	edges           []*edge
	closed          []*edge
	procDeletes     []*procState
	endpointDeletes []*endpointState
}

// heartbeat adds every tracked entity and active edge that is not already
// being reported this cycle.
func (ev *events) heartbeat(g *Graph) {
	ev.endpoints = mergeUnique(ev.endpoints, mapValues(g.endpoints))
	ev.procs = mergeUnique(ev.procs, mapValues(g.procs))
	ev.edges = mergeUnique(ev.edges, mapValues(g.edges))
}

func mapValues[K comparable, V any](m map[K]V) []V {
	out := make([]V, 0, len(m))
	for _, v := range m {
		out = append(out, v)
	}
	return out
}

func mergeUnique[T comparable](a, b []T) []T {
	seen := make(map[T]struct{}, len(a))
	for _, x := range a {
		seen[x] = struct{}{}
	}
	for _, x := range b {
		if _, ok := seen[x]; !ok {
			a = append(a, x)
		}
	}
	return a
}

func (ev *events) emit(g *Graph, now time.Time, sink Sink) {
	ts := pcommon.NewTimestampFromTime(now)
	newRecord := func(name string, w Workload) pcommon.Map {
		lr := sink(w).AppendEmpty()
		lr.SetEventName(name)
		lr.SetTimestamp(ts)
		lr.SetObservedTimestamp(ts)
		return lr.Attributes()
	}

	if g.opts.EntityEvents {
		slices.SortFunc(ev.endpoints, func(a, b *endpointState) int { return compareEndpointKey(a.key, b.key) })
		for _, ep := range ev.endpoints {
			g.endpointState(newRecord(eventEntityState, ep.workload), ep)
		}
		slices.SortFunc(ev.procs, func(a, b *procState) int { return compareProcKey(a.key, b.key) })
		for _, ps := range ev.procs {
			g.processState(newRecord(eventEntityState, ps.workload), ps)
		}
	}
	if g.opts.EdgeEvents {
		slices.SortFunc(ev.edges, compareEdges)
		for _, e := range ev.edges {
			g.edgeEvent(newRecord(eventDependency, e.workload), e, stateActive)
		}
		slices.SortFunc(ev.closed, compareEdges)
		for _, e := range ev.closed {
			g.edgeEvent(newRecord(eventDependency, e.workload), e, stateClosed)
		}
	}
	if g.opts.EntityEvents {
		slices.SortFunc(ev.procDeletes, func(a, b *procState) int { return compareProcKey(a.key, b.key) })
		for _, ps := range ev.procDeletes {
			attrs := newRecord(eventEntityDelete, ps.workload)
			attrs.PutStr(attrEntityType, entityTypeProcess)
			g.processID(attrs.PutEmptyMap(attrEntityID), ps)
			attrs.PutStr(attrEntityDeleteReason, deleteReasonExpired)
		}
		slices.SortFunc(ev.endpointDeletes, func(a, b *endpointState) int { return compareEndpointKey(a.key, b.key) })
		for _, ep := range ev.endpointDeletes {
			attrs := newRecord(eventEntityDelete, ep.workload)
			attrs.PutStr(attrEntityType, entityTypeEndpoint)
			g.endpointID(attrs.PutEmptyMap(attrEntityID), ep.key)
			attrs.PutStr(attrEntityDeleteReason, deleteReasonExpired)
		}
	}
}

func (g *Graph) reportIntervalSeconds() int64 {
	return int64(g.opts.ReportInterval / time.Second)
}

func (g *Graph) endpointID(m pcommon.Map, k endpointKey) {
	m.PutStr(attrNetworkTransport, string(k.transport))
	m.PutStr(attrServerAddress, k.addr.String())
	m.PutStr(attrServerPort, strconv.Itoa(int(k.port)))
	if g.opts.NetworkScopeID != "" {
		m.PutStr(attrNetworkScopeID, g.opts.NetworkScopeID)
	}
}

func (g *Graph) endpointState(attrs pcommon.Map, ep *endpointState) {
	attrs.PutStr(attrEntityType, entityTypeEndpoint)
	g.endpointID(attrs.PutEmptyMap(attrEntityID), ep.key)
	desc := attrs.PutEmptyMap(attrEntityDescription)
	desc.PutStr(attrHostID, g.opts.HostID)
	desc.PutStr(attrEndpointBind, ep.bind)
	attrs.PutInt(attrEntityReportInterval, g.reportIntervalSeconds())
}

func (g *Graph) processID(m pcommon.Map, ps *procState) {
	m.PutStr(attrHostID, g.opts.HostID)
	m.PutStr(attrProcessPID, strconv.Itoa(int(ps.key.pid)))
	if ps.key.created != 0 {
		m.PutStr(attrProcessCreationTime, formatTime(time.UnixMilli(ps.key.created)))
	}
}

func (g *Graph) processState(attrs pcommon.Map, ps *procState) {
	attrs.PutStr(attrEntityType, entityTypeProcess)
	g.processID(attrs.PutEmptyMap(attrEntityID), ps)
	desc := attrs.PutEmptyMap(attrEntityDescription)
	putNonEmpty(desc, attrProcessExecutableName, ps.info.ExeName)
	putNonEmpty(desc, attrProcessExecutablePath, ps.info.ExePath)
	putNonEmpty(desc, attrProcessOwner, ps.info.Owner)
	putNonEmpty(desc, attrServiceName, ps.info.ServiceName)
	putNonEmpty(desc, attrServiceNameSource, ps.info.ServiceNameSource)
	putNonEmpty(desc, attrContainerID, ps.info.ContainerID)
	putNonEmpty(desc, attrK8sPodUID, ps.info.PodUID)
	attrs.PutInt(attrEntityReportInterval, g.reportIntervalSeconds())
	rels := attrs.PutEmptySlice(attrEntityRelationships)
	for _, r := range ps.rels {
		m := rels.AppendEmpty().SetEmptyMap()
		m.PutStr(attrRelationshipType, r.typ)
		if r.typ == relRunsOn {
			m.PutStr(attrEntityType, entityTypeHost)
			m.PutEmptyMap(attrEntityID).PutStr(attrHostID, g.opts.HostID)
			continue
		}
		m.PutStr(attrEntityType, entityTypeEndpoint)
		g.endpointID(m.PutEmptyMap(attrEntityID), r.endpoint)
	}
}

func (g *Graph) edgeEvent(attrs pcommon.Map, e *edge, state string) {
	k := e.key
	attrs.PutStr(attrDepDirection, string(k.dir))
	attrs.PutStr(attrDepState, state)
	attrs.PutStr(attrNetworkTransport, string(k.transport))
	attrs.PutStr(attrNetworkType, networkType(k.serverAddr))
	if k.proc.pid != 0 {
		attrs.PutInt(attrProcessPID, int64(k.proc.pid))
		if k.proc.created != 0 {
			attrs.PutStr(attrProcessCreationTime, formatTime(time.UnixMilli(k.proc.created)))
		}
		putNonEmpty(attrs, attrProcessExecutableName, e.info.ExeName)
		putNonEmpty(attrs, attrServiceName, e.info.ServiceName)
		putNonEmpty(attrs, attrServiceNameSource, e.info.ServiceNameSource)
	} else {
		attrs.PutBool(attrDepPartial, true)
	}
	if e.clientAddr.IsValid() {
		attrs.PutStr(attrClientAddress, e.clientAddr.String())
	}
	attrs.PutStr(attrServerAddress, k.serverAddr.String())
	attrs.PutInt(attrServerPort, int64(k.serverPort))
	if g.opts.NetworkScopeID != "" {
		attrs.PutStr(attrNetworkScopeID, g.opts.NetworkScopeID)
	}
	attrs.PutInt(attrDepConnectionsCurrent, int64(e.current))
	attrs.PutInt(attrDepConnectionsPending, int64(e.pending))
	attrs.PutStr(attrDepFirstSeen, formatTime(e.firstSeen))
	attrs.PutStr(attrDepLastSeen, formatTime(e.lastSeen))
	if k.peer.pid != 0 {
		attrs.PutStr(attrDepResolution, resolutionResolved)
		pidKey, exeKey, svcKey := attrServerProcessPID, attrServerProcessExeName, attrServerServiceName
		if k.dir == dirInbound {
			pidKey, exeKey, svcKey = attrClientProcessPID, attrClientProcessExeName, attrClientServiceName
		}
		attrs.PutInt(pidKey, int64(k.peer.pid))
		putNonEmpty(attrs, exeKey, e.peerInfo.ExeName)
		putNonEmpty(attrs, svcKey, e.peerInfo.ServiceName)
	} else {
		attrs.PutStr(attrDepResolution, resolutionUnresolved)
	}
}

func putNonEmpty(m pcommon.Map, k, v string) {
	if v != "" {
		m.PutStr(k, v)
	}
}

func formatTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

func networkType(a netip.Addr) string {
	if a.Is4() {
		return "ipv4"
	}
	return "ipv6"
}

func compareProcKey(a, b procKey) int {
	return cmp.Or(cmp.Compare(a.pid, b.pid), cmp.Compare(a.created, b.created))
}

func compareEndpointKey(a, b endpointKey) int {
	return cmp.Or(
		strings.Compare(string(a.transport), string(b.transport)),
		a.addr.Compare(b.addr),
		cmp.Compare(a.port, b.port),
	)
}

func compareEdges(a, b *edge) int {
	x, y := a.key, b.key
	return cmp.Or(
		strings.Compare(string(x.dir), string(y.dir)),
		compareProcKey(x.proc, y.proc),
		strings.Compare(string(x.transport), string(y.transport)),
		x.serverAddr.Compare(y.serverAddr),
		cmp.Compare(x.serverPort, y.serverPort),
		x.clientAddr.Compare(y.clientAddr),
		compareProcKey(x.peer, y.peer),
	)
}

func sortRelationships(rs []relationship) {
	order := map[string]int{relRunsOn: 0, relListensOn: 1, relConnectsTo: 2}
	slices.SortFunc(rs, func(a, b relationship) int {
		return cmp.Or(cmp.Compare(order[a.typ], order[b.typ]), compareEndpointKey(a.endpoint, b.endpoint))
	})
}

func relSignature(rs []relationship) string {
	var b strings.Builder
	for _, r := range rs {
		b.WriteString(r.typ)
		b.WriteByte('|')
		b.WriteString(string(r.endpoint.transport))
		b.WriteByte('|')
		if r.endpoint.addr.IsValid() {
			b.WriteString(r.endpoint.addr.String())
		}
		b.WriteByte('|')
		b.WriteString(strconv.Itoa(int(r.endpoint.port)))
		b.WriteByte(';')
	}
	return b.String()
}
