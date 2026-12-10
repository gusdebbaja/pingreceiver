// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package connectiongraphreceiver // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver"

import (
	"context"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"

	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/metadata"
	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/process"
)

// NewFactory creates a factory for the connection_graph receiver.
func NewFactory() receiver.Factory {
	return receiver.NewFactory(
		metadata.Type,
		createDefaultConfig,
		receiver.WithLogs(createLogsReceiver, metadata.LogsStability),
	)
}

func createDefaultConfig() component.Config {
	return &Config{
		CollectionInterval: 30 * time.Second,
		ReportInterval:     30 * time.Minute,
		EdgeTTL:            15 * time.Minute,
		IncludeLoopback:    true,
		ServiceNameHints:   []string{process.SourceOTelEnv, process.SourceSystemdUnit, process.SourceWindowsService, process.SourceExe},
		NetworkNamespaces:  NetworkNamespacesAll,
		MaxEdges:           5000,
		Exclude: ExcludeConfig{
			Ports: []uint16{22, 3389, 5985, 5986},
			Self:  true,
		},
		Outputs: OutputsConfig{
			EntityEvents: true,
			EdgeEvents:   true,
		},
	}
}

func createLogsReceiver(
	_ context.Context,
	set receiver.Settings,
	cfg component.Config,
	next consumer.Logs,
) (receiver.Logs, error) {
	return newReceiver(set, cfg.(*Config), next, defaultDeps(cfg.(*Config)))
}
