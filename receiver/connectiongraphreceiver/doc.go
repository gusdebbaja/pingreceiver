// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:generate make mdatagen

// Package connectiongraphreceiver reads the host's socket table on each
// collection interval, ties every socket to its owning process, infers the
// direction of each connection from the host's own listener table, and emits
// the resulting dependency graph as entity events (process and
// network.endpoint entities with listens_on / connects_to relationships) and
// flat network.dependency events.
package connectiongraphreceiver // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver"
