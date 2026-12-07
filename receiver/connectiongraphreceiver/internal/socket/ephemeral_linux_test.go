// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package socket

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestParsePortRange(t *testing.T) {
	r, ok := parsePortRange("32768\t60999\n")
	assert.True(t, ok)
	assert.Equal(t, PortRange{First: 32768, Last: 60999}, r)
	for _, bad := range []string{"", "1", "a b", "0 10", "10 5"} {
		_, ok := parsePortRange(bad)
		assert.False(t, ok, bad)
	}
}
