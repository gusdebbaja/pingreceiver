// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Package socket defines the OS-neutral view of a host's socket table and the
// SocketLister interface that per-OS sources implement.
package socket // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/socket"

import (
	"context"
	"errors"
	"net/netip"
)

// Transport is the L4 protocol of a socket, using network.transport values.
type Transport string

const (
	TransportTCP Transport = "tcp"
	TransportUDP Transport = "udp"
)

// State is a normalised socket state. Only the states the receiver acts on are
// distinguished; everything else maps to StateOther.
type State string

const (
	StateListen      State = "LISTEN"
	StateEstablished State = "ESTABLISHED"
	StateSynSent     State = "SYN_SENT"
	// StateNone is used for UDP sockets, which have no connection state.
	StateNone  State = "NONE"
	StateOther State = "OTHER"
)

// Socket is one row of the socket table.
type Socket struct {
	Transport  Transport
	State      State
	LocalAddr  netip.Addr
	LocalPort  uint16
	RemoteAddr netip.Addr
	RemotePort uint16
	// PID of the owning process; 0 when it is unknown (for example when the
	// agent lacks the rights to map the socket to a process).
	PID int32
}

// Lister returns a snapshot of the sockets the receiver cares about.
type Lister interface {
	List(ctx context.Context) ([]Socket, error)
}

// ErrUnsupportedPlatform is returned by sources on operating systems that the
// receiver does not support yet.
var ErrUnsupportedPlatform = errors.New("connection_graph: socket listing is not supported on this platform")

// PortRange is an inclusive port range, used for the OS ephemeral range.
type PortRange struct {
	First uint16
	Last  uint16
}

// Contains reports whether p is inside the range.
func (r PortRange) Contains(p uint16) bool {
	return r.First != 0 && p >= r.First && p <= r.Last
}

// IANADynamicRange is the IANA dynamic/private range, which is also the
// Windows default since Vista.
var IANADynamicRange = PortRange{First: 49152, Last: 65535}

// NormalizeAddr unmaps IPv4-mapped IPv6 addresses so that a connection to a
// dual-stack listener compares equal to its IPv4 form, and drops any zone.
func NormalizeAddr(a netip.Addr) netip.Addr {
	return a.Unmap().WithZone("")
}
