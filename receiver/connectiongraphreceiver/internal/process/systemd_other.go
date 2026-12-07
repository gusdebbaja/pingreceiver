// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build !linux

package process // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/process"

func systemdUnit(int32) string { return "" }
