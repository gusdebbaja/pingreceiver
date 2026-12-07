// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package socket

import (
	"net/netip"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestPortRange(t *testing.T) {
	r := PortRange{First: 32768, Last: 60999}
	assert.True(t, r.Contains(32768))
	assert.True(t, r.Contains(60999))
	assert.False(t, r.Contains(61000))
	assert.False(t, PortRange{}.Contains(0))
}

func TestNormalizeAddr(t *testing.T) {
	assert.Equal(t, netip.MustParseAddr("10.0.0.1"), NormalizeAddr(netip.MustParseAddr("::ffff:10.0.0.1")))
	assert.Equal(t, netip.MustParseAddr("fe80::1"), NormalizeAddr(netip.MustParseAddr("fe80::1%eth0")))
}

func TestDefaultEphemeralRange(t *testing.T) {
	r := DefaultEphemeralRange()
	assert.NotZero(t, r.First)
	assert.LessOrEqual(t, r.First, r.Last)
}
