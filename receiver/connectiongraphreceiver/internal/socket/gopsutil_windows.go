// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build windows

package socket // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/socket"

import (
	"context"
	"fmt"
	"net/netip"
	"syscall"

	"github.com/shirou/gopsutil/v4/net"
)

// GopsutilLister lists sockets with gopsutil, which calls the IP Helper API
// (GetExtendedTcpTable / GetExtendedUdpTable) and gets the owning PID
// directly. Windows has no per-container network namespaces to walk, so
// ListerOptions.AllNetworkNamespaces is ignored.
type GopsutilLister struct{}

// NewDefaultLister returns the platform's default Lister.
func NewDefaultLister(ListerOptions) Lister { return GopsutilLister{} }

// List implements Lister.
func (l GopsutilLister) List(ctx context.Context) (Snapshot, error) {
	sockets, err := l.list(ctx)
	return Snapshot{Sockets: sockets}, err
}

func (GopsutilLister) list(ctx context.Context) ([]Socket, error) {
	var out []Socket
	for _, kind := range []string{"tcp", "udp"} {
		conns, err := net.ConnectionsWithContext(ctx, kind)
		if err != nil {
			return nil, fmt.Errorf("list %s sockets: %w", kind, err)
		}
		for _, c := range conns {
			if s, ok := fromGopsutil(c); ok {
				out = append(out, s)
			}
		}
	}
	return out, nil
}

func fromGopsutil(c net.ConnectionStat) (Socket, bool) {
	var s Socket
	switch c.Type {
	case syscall.SOCK_STREAM:
		s.Transport = TransportTCP
		s.State = normalizeState(c.Status)
	case syscall.SOCK_DGRAM:
		s.Transport = TransportUDP
		s.State = StateNone
	default:
		return Socket{}, false
	}
	la, err := netip.ParseAddr(c.Laddr.IP)
	if err != nil {
		return Socket{}, false
	}
	s.LocalAddr = NormalizeAddr(la)
	s.LocalPort = uint16(c.Laddr.Port)
	if c.Raddr.IP != "" {
		if ra, err := netip.ParseAddr(c.Raddr.IP); err == nil {
			s.RemoteAddr = NormalizeAddr(ra)
			s.RemotePort = uint16(c.Raddr.Port)
		}
	}
	s.PID = c.Pid
	return s, true
}

func normalizeState(status string) State {
	switch status {
	case "LISTEN":
		return StateListen
	case "ESTABLISHED":
		return StateEstablished
	case "SYN_SENT":
		return StateSynSent
	case "", "NONE":
		return StateNone
	default:
		return StateOther
	}
}
