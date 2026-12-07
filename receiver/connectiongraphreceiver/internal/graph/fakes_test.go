// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package graph

import (
	"context"
	"errors"
	"net/netip"
	"time"

	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/process"
	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/socket"
)

// fakeResolver resolves PIDs from a fixed table.
type fakeResolver map[int32]process.Info

func (f fakeResolver) Resolve(_ context.Context, pid int32) (process.Info, error) {
	if info, ok := f[pid]; ok {
		return info, nil
	}
	return process.Info{}, errors.New("no such process")
}

func addrs(s ...string) HostAddrsFunc {
	out := make([]netip.Addr, 0, len(s))
	for _, a := range s {
		out = append(out, netip.MustParseAddr(a))
	}
	return func() ([]netip.Addr, error) { return out, nil }
}

func tcp(state socket.State, local, remote string, pid int32) socket.Socket {
	s := socket.Socket{Transport: socket.TransportTCP, State: state, PID: pid}
	lp := netip.MustParseAddrPort(local)
	s.LocalAddr, s.LocalPort = socket.NormalizeAddr(lp.Addr()), lp.Port()
	if remote != "" {
		rp := netip.MustParseAddrPort(remote)
		s.RemoteAddr, s.RemotePort = socket.NormalizeAddr(rp.Addr()), rp.Port()
	}
	return s
}

func listen(local string, pid int32) socket.Socket {
	return tcp(socket.StateListen, local, "", pid)
}

func est(local, remote string, pid int32) socket.Socket {
	return tcp(socket.StateEstablished, local, remote, pid)
}

func udp(local string, pid int32) socket.Socket {
	lp := netip.MustParseAddrPort(local)
	return socket.Socket{Transport: socket.TransportUDP, State: socket.StateNone, LocalAddr: lp.Addr(), LocalPort: lp.Port(), PID: pid}
}

var t0 = time.Date(2026, 12, 1, 3, 0, 0, 0, time.UTC)

func defaultOptions() Options {
	return Options{
		HostID:           "host-a",
		NetworkScopeID:   "vpc-test",
		IncludeLoopback:  true,
		ExcludePorts:     []uint16{22},
		ExcludeProcesses: []string{"otelcol-contrib"},
		EdgeTTL:          15 * time.Minute,
		ReportInterval:   30 * time.Minute,
		MaxEdges:         100,
		EphemeralRange:   socket.PortRange{First: 32768, Last: 60999},
		EntityEvents:     true,
		EdgeEvents:       true,
	}
}

// Processes of the reference host.
var (
	postgres = process.Info{PID: 100, CreationTime: t0.Add(-48 * time.Hour), ExeName: "postgres", ExePath: "/usr/lib/postgresql/16/bin/postgres", Owner: "postgres", ServiceName: "postgresql", ServiceNameSource: process.SourceSystemdUnit}
	java     = process.Info{PID: 200, CreationTime: t0.Add(-time.Hour), ExeName: "java", ExePath: "/usr/bin/java", Owner: "app", ServiceName: "order-service", ServiceNameSource: process.SourceOTelEnv}
	sshd     = process.Info{PID: 300, CreationTime: t0.Add(-72 * time.Hour), ExeName: "sshd", ExePath: "/usr/sbin/sshd", Owner: "root", ServiceName: "ssh", ServiceNameSource: process.SourceSystemdUnit}
	named    = process.Info{PID: 400, CreationTime: t0.Add(-72 * time.Hour), ExeName: "named", ExePath: "/usr/sbin/named", Owner: "bind", ServiceName: "named", ServiceNameSource: process.SourceSystemdUnit}
	otelcol  = process.Info{PID: 999, CreationTime: t0.Add(-2 * time.Hour), ExeName: "otelcol-contrib", ExePath: "/usr/bin/otelcol-contrib", Owner: "otel", ServiceName: "otelcol-contrib", ServiceNameSource: process.SourceExe}
)

func referenceResolver() fakeResolver {
	return fakeResolver{100: postgres, 200: java, 300: sshd, 400: named, 999: otelcol}
}

func referenceAddrs() HostAddrsFunc {
	return addrs("10.0.0.5", "127.0.0.1", "::1", "fe80::1")
}

// referenceSnapshot is a small but complete host: a database listening on
// a wildcard, an app with pooled outbound connections, a same-host
// connection, admin and collector noise, UDP and an unattributed socket.
func referenceSnapshot() []socket.Socket {
	return []socket.Socket{
		// postgres listens on every IPv4 address.
		listen("0.0.0.0:5432", 100),
		// two remote clients from the same host fold into one inbound edge.
		est("10.0.0.5:5432", "10.0.0.20:50001", 100),
		est("10.0.0.5:5432", "10.0.0.20:50002", 100),
		// java: a pool of three to a remote database (one edge) ...
		est("10.0.0.5:41000", "10.0.0.9:5432", 200),
		est("10.0.0.5:41001", "10.0.0.9:5432", 200),
		est("10.0.0.5:41002", "10.0.0.9:5432", 200),
		// ... a connection still being set up (a failing dependency) ...
		tcp(socket.StateSynSent, "10.0.0.5:41003", "10.0.0.10:6379", 200),
		// ... and the local postgres over loopback; both ends are visible.
		est("127.0.0.1:42000", "127.0.0.1:5432", 200),
		est("127.0.0.1:5432", "127.0.0.1:42000", 100),
		// sshd: admin port, excluded.
		listen("0.0.0.0:22", 300),
		est("10.0.0.5:22", "10.0.0.30:51515", 300),
		// named: a UDP listener, and an unconnected client socket on an
		// ephemeral port that must not count as a listener.
		udp("0.0.0.0:53", 400),
		udp("0.0.0.0:51000", 400),
		// a socket the agent could not attribute to a process.
		est("10.0.0.5:40000", "10.0.0.11:443", 0),
		// the collector's own export connection, excluded by name.
		est("10.0.0.5:43000", "10.0.0.50:4317", 999),
		// a connection whose listener has closed: the tie-breaker makes
		// postgres the server because the peer port is ephemeral.
		est("10.0.0.5:6000", "10.0.0.21:55000", 100),
		// TIME_WAIT and friends are ignored.
		tcp(socket.StateOther, "10.0.0.5:41500", "10.0.0.9:5432", 0),
	}
}

// without returns the snapshot minus sockets matching drop.
func without(ss []socket.Socket, drop func(socket.Socket) bool) []socket.Socket {
	var out []socket.Socket
	for _, s := range ss {
		if !drop(s) {
			out = append(out, s)
		}
	}
	return out
}
