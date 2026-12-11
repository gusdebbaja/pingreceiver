// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package connectiongraphreceiver // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver"

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/collector/confmap"

	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/process"
	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/socket"
)

// Config defines the configuration of the connection_graph receiver.
type Config struct {
	// CollectionInterval is how often the socket table is read.
	CollectionInterval time.Duration `mapstructure:"collection_interval"`
	// ReportInterval is the heartbeat: every tracked entity and active edge is
	// re-sent at this interval even when nothing changed. Also reported as
	// entity.report.interval.
	ReportInterval time.Duration `mapstructure:"report_interval"`
	// EdgeTTL is how long an edge is kept after its last connection was seen.
	EdgeTTL time.Duration `mapstructure:"edge_ttl"`
	// IncludeLoopback keeps connections where both ends are on this host
	// (loopback or one of the host's own addresses).
	IncludeLoopback bool `mapstructure:"include_loopback"`
	// NetworkScopeID is a fleet-defined label (site, network zone, VPC ID)
	// added to every endpoint identity, so that overlapping private ranges
	// in different networks do not join.
	NetworkScopeID string `mapstructure:"network_scope_id"`
	// HostID overrides the host.id the receiver detects (the machine ID on
	// Linux, MachineGuid on Windows). It must match host.id as set by the
	// resourcedetection processor for joins to work.
	HostID string `mapstructure:"host_id"`
	// ServiceNameHints are tried in order to name each process.
	ServiceNameHints []string `mapstructure:"service_name_hints"`
	// EphemeralPortRange overrides the OS ephemeral range ("first-last"),
	// used as a tie-breaker for direction and to ignore unconnected UDP
	// client sockets.
	EphemeralPortRange string `mapstructure:"ephemeral_port_range"`
	// NetworkNamespaces selects which network namespaces are read on Linux:
	// "all" (the default) also reads every container's and pod's namespace,
	// "host" only reads the collector's own. Ignored on other platforms.
	NetworkNamespaces string `mapstructure:"network_namespaces"`
	// MaxEdges caps the number of tracked edges; new edges beyond it are
	// dropped and counted.
	MaxEdges int `mapstructure:"max_edges"`

	Exclude ExcludeConfig `mapstructure:"exclude"`
	Outputs OutputsConfig `mapstructure:"outputs"`

	// prevent unkeyed literal initialization
	_ struct{}
}

// ExcludeConfig lists sockets to ignore.
type ExcludeConfig struct {
	// Ports drops edges and listeners whose server port is listed, in both
	// directions (e.g. 22 and 3389 admin traffic).
	Ports []uint16 `mapstructure:"ports"`
	// Processes drops sockets owned by these executable names
	// (case-insensitive, ".exe" optional).
	Processes []string `mapstructure:"processes"`
	// Self drops sockets owned by the collector process itself.
	Self bool `mapstructure:"self"`
}

// OutputsConfig selects which event families are emitted.
type OutputsConfig struct {
	EntityEvents bool `mapstructure:"entity_events"`
	EdgeEvents   bool `mapstructure:"edge_events"`
}

// Values of network_namespaces.
const (
	NetworkNamespacesAll  = "all"
	NetworkNamespacesHost = "host"
)

var _ confmap.Validator = (*Config)(nil)

// Validate checks the configuration.
func (cfg *Config) Validate() error {
	var errs []error
	if cfg.CollectionInterval <= 0 {
		errs = append(errs, errors.New("collection_interval must be greater than 0"))
	}
	if cfg.ReportInterval < cfg.CollectionInterval {
		errs = append(errs, errors.New("report_interval must be at least collection_interval"))
	}
	if cfg.EdgeTTL < cfg.CollectionInterval {
		errs = append(errs, errors.New("edge_ttl must be at least collection_interval"))
	}
	if cfg.MaxEdges <= 0 {
		errs = append(errs, errors.New("max_edges must be greater than 0"))
	}
	for _, h := range cfg.ServiceNameHints {
		if !slices.Contains(process.KnownHints, h) {
			errs = append(errs, fmt.Errorf("unknown service_name_hints value %q (valid: %s)", h, strings.Join(process.KnownHints, ", ")))
		}
	}
	if cfg.EphemeralPortRange != "" {
		if _, err := parsePortRange(cfg.EphemeralPortRange); err != nil {
			errs = append(errs, err)
		}
	}
	switch cfg.NetworkNamespaces {
	case NetworkNamespacesAll, NetworkNamespacesHost:
	default:
		errs = append(errs, fmt.Errorf("network_namespaces must be %q or %q, got %q", NetworkNamespacesAll, NetworkNamespacesHost, cfg.NetworkNamespaces))
	}
	if !cfg.Outputs.EntityEvents && !cfg.Outputs.EdgeEvents {
		errs = append(errs, errors.New("at least one of outputs.entity_events and outputs.edge_events must be enabled"))
	}
	return errors.Join(errs...)
}

func parsePortRange(s string) (socket.PortRange, error) {
	first, last, ok := strings.Cut(s, "-")
	if !ok {
		return socket.PortRange{}, fmt.Errorf("ephemeral_port_range %q must look like first-last", s)
	}
	a, err1 := strconv.ParseUint(strings.TrimSpace(first), 10, 16)
	b, err2 := strconv.ParseUint(strings.TrimSpace(last), 10, 16)
	if err1 != nil || err2 != nil || a == 0 || a > b {
		return socket.PortRange{}, fmt.Errorf("ephemeral_port_range %q is not a valid port range", s)
	}
	return socket.PortRange{First: uint16(a), Last: uint16(b)}, nil
}
