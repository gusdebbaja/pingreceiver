// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build !linux && !windows

package socket // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/socket"

import "context"

type unsupportedLister struct{}

// NewDefaultLister returns a Lister that always fails on this platform.
func NewDefaultLister(ListerOptions) Lister { return unsupportedLister{} }

func (unsupportedLister) List(context.Context) (Snapshot, error) {
	return Snapshot{}, ErrUnsupportedPlatform
}

// DefaultEphemeralRange returns the IANA range on unsupported platforms.
func DefaultEphemeralRange() PortRange { return IANADynamicRange }
