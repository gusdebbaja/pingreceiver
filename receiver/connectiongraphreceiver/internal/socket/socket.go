// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Package socket defines the OS-neutral view of a host's socket table and the
// Lister interface that per-OS sources implement.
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
	// NetNS identifies the network namespace the socket lives in (the inode
	// of its /proc/<pid>/ns/net link on Linux). HostNetNS (0) is the
	// collector's own namespace, which is the host's when the collector runs
	// on the host network.
	NetNS uint64
}

// HostNetNS is the NetNS value of the collector's own network namespace.
const HostNetNS uint64 = 0

// Namespace describes a network namespace other than the collector's own,
// for example a Kubernetes pod or a container.
type Namespace struct {
	// Addrs are the namespace's local addresses, loopback included.
	Addrs []netip.Addr
}

// Snapshot is one reading of the socket tables.
type Snapshot struct {
	Sockets []Socket
	// Namespaces describes every NetNS other than HostNetNS that appears
	// in Sockets.
	Namespaces map[uint64]Namespace
}

// Lister returns a snapshot of the sockets the receiver cares about.
type Lister interface {
	List(ctx context.Context) (Snapshot, error)
}

// ListerOptions configures the default Lister.
type ListerOptions struct {
	// AllNetworkNamespaces also reads the socket tables of every other
	// network namespace on the host (containers, Kubernetes pods). Linux
	// only; ignored elsewhere.
	AllNetworkNamespaces bool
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
