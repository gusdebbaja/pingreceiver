// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package connectiongraphreceiver

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/confmap/confmaptest"

	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/metadata"
)

func TestLoadConfig(t *testing.T) {
	cm, err := confmaptest.LoadConf(filepath.Join("testdata", "config.yaml"))
	require.NoError(t, err)

	tests := []struct {
		id       component.ID
		expected component.Config
	}{
		{
			id:       component.NewID(metadata.Type),
			expected: createDefaultConfig(),
		},
		{
			id: component.NewIDWithName(metadata.Type, "custom"),
			expected: &Config{
				CollectionInterval: time.Minute,
				ReportInterval:     2 * time.Hour,
				EdgeTTL:            30 * time.Minute,
				IncludeLoopback:    false,
				NetworkScopeID:     "vpc-0a1b",
				HostID:             "i-0db7",
				ServiceNameHints:   []string{"otel_env", "exe"},
				EphemeralPortRange: "49152-65535",
				NetworkNamespaces:  "host",
				MaxEdges:           1000,
				Exclude: ExcludeConfig{
					Ports:     []uint16{22},
					Processes: []string{"otelcol-contrib", "splunkd"},
					Self:      false,
				},
				Outputs: OutputsConfig{EntityEvents: true, EdgeEvents: false},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.id.String(), func(t *testing.T) {
			cfg := NewFactory().CreateDefaultConfig()
			sub, err := cm.Sub(tt.id.String())
			require.NoError(t, err)
			require.NoError(t, sub.Unmarshal(cfg))
			require.NoError(t, confmap.Validate(cfg))
			assert.Equal(t, tt.expected, cfg)
		})
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
		errMsg string
	}{
		{"zero interval", func(c *Config) { c.CollectionInterval = 0 }, "collection_interval must be greater than 0"},
		{"short report", func(c *Config) { c.ReportInterval = time.Second }, "report_interval must be at least collection_interval"},
		{"short ttl", func(c *Config) { c.EdgeTTL = time.Second }, "edge_ttl must be at least collection_interval"},
		{"no edges", func(c *Config) { c.MaxEdges = 0 }, "max_edges must be greater than 0"},
		{"bad hint", func(c *Config) { c.ServiceNameHints = []string{"guess"} }, `unknown service_name_hints value "guess"`},
		{"bad range", func(c *Config) { c.EphemeralPortRange = "60000" }, "must look like first-last"},
		{"inverted range", func(c *Config) { c.EphemeralPortRange = "60000-50000" }, "is not a valid port range"},
		{"bad namespaces", func(c *Config) { c.NetworkNamespaces = "pods" }, `network_namespaces must be "all" or "host"`},
		{"no outputs", func(c *Config) { c.Outputs = OutputsConfig{} }, "at least one of outputs"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := createDefaultConfig().(*Config)
			tt.mutate(cfg)
			assert.ErrorContains(t, cfg.Validate(), tt.errMsg)
		})
	}
	assert.NoError(t, createDefaultConfig().(*Config).Validate())
}
