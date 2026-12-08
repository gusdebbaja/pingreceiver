// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package process // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/process"

func runningServices() (map[int32][]string, error) { return nil, nil }
