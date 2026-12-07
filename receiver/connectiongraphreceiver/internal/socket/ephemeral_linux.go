// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package socket // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/socket"

import (
	"os"
	"strconv"
	"strings"
)

const ipLocalPortRangePath = "/proc/sys/net/ipv4/ip_local_port_range"

// DefaultEphemeralRange reads net.ipv4.ip_local_port_range, falling back to
// the kernel default (32768-60999) when it cannot be read.
func DefaultEphemeralRange() PortRange {
	b, err := os.ReadFile(ipLocalPortRangePath)
	if err != nil {
		return PortRange{First: 32768, Last: 60999}
	}
	if r, ok := parsePortRange(string(b)); ok {
		return r
	}
	return PortRange{First: 32768, Last: 60999}
}

func parsePortRange(s string) (PortRange, bool) {
	f := strings.Fields(s)
	if len(f) != 2 {
		return PortRange{}, false
	}
	a, err1 := strconv.ParseUint(f[0], 10, 16)
	b, err2 := strconv.ParseUint(f[1], 10, 16)
	if err1 != nil || err2 != nil || a == 0 || a > b {
		return PortRange{}, false
	}
	return PortRange{First: uint16(a), Last: uint16(b)}, true
}
