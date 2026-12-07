// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build windows

package socket // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/socket"

// DefaultEphemeralRange returns the Windows default dynamic port range.
//
// TODO: read the configured range (netsh int ipv4 show dynamicport tcp, i.e.
// the TCPIP DynamicPortRange settings) instead of assuming the default. It
// can be overridden with the ephemeral_port_range setting meanwhile.
func DefaultEphemeralRange() PortRange { return IANADynamicRange }
