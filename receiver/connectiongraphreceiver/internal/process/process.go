// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Package process maps a PID to a stable process identity and the
// descriptive attributes the receiver reports for it.
package process // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/process"

import (
	"context"
	"slices"
	"strings"
	"time"
)

// Service name sources, in the vocabulary of service.name.source.
const (
	SourceOTelEnv        = "otel_env"
	SourceSystemdUnit    = "systemd_unit"
	SourceWindowsService = "windows_service"
	SourceExe            = "exe"
)

// KnownHints lists the service_name_hints values the receiver understands.
var KnownHints = []string{SourceOTelEnv, SourceSystemdUnit, SourceWindowsService, SourceExe}

// Info describes one process. PID and CreationTime together identify it, so
// a reused PID never merges two processes.
type Info struct {
	PID          int32
	CreationTime time.Time
	ExeName      string
	ExePath      string
	Owner        string
	// ServiceName is a best-effort hint, ServiceNameSource says where it came
	// from (one of the Source* constants). Both are empty when no hint matched.
	ServiceName       string
	ServiceNameSource string
	// ContainerID is set when the process runs in a container (Linux).
	ContainerID string
	// PodUID is set when the process runs in a Kubernetes pod (Linux).
	PodUID string
}

// Resolver resolves a PID to an Info. Implementations should cache by
// (PID, creation time) and return a partially filled Info when they lack the
// rights to read some attributes, rather than failing.
type Resolver interface {
	Resolve(ctx context.Context, pid int32) (Info, error)
}

// ServiceNameFromEnv extracts a service name from a process environment,
// honouring OTEL_SERVICE_NAME first and then service.name inside
// OTEL_RESOURCE_ATTRIBUTES. Only these two keys are ever read.
func ServiceNameFromEnv(env []string) string {
	var resAttrs string
	for _, kv := range env {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		switch k {
		case "OTEL_SERVICE_NAME":
			if v != "" {
				return v
			}
		case "OTEL_RESOURCE_ATTRIBUTES":
			resAttrs = v
		}
	}
	for _, pair := range strings.Split(resAttrs, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(pair), "=")
		if ok && strings.TrimSpace(k) == "service.name" && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// SystemdUnitFromCgroup returns the name of the systemd service unit found in
// the contents of /proc/<pid>/cgroup, without the ".service" suffix.
func SystemdUnitFromCgroup(cgroup string) string {
	for _, line := range strings.Split(cgroup, "\n") {
		// hierarchy-ID:controller-list:cgroup-path
		parts := strings.SplitN(line, ":", 3)
		if len(parts) != 3 {
			continue
		}
		segs := strings.Split(parts[2], "/")
		for i := len(segs) - 1; i >= 0; i-- {
			if unit, ok := strings.CutSuffix(segs[i], ".service"); ok && unit != "" {
				// Template instances like getty@tty1 keep their instance name.
				return unit
			}
		}
	}
	return ""
}

// ServiceNameFromServices names a process from the Windows services it
// hosts. A shared svchost.exe can host several services, and without the
// owning module of each socket the receiver cannot tell which one owns it,
// so their sorted names are joined with "+".
func ServiceNameFromServices(names []string) string {
	if len(names) == 0 {
		return ""
	}
	sorted := slices.Clone(names)
	slices.Sort(sorted)
	return strings.Join(slices.Compact(sorted), "+")
}

// ExeServiceName derives a service name from an executable name by dropping a
// Windows ".exe" suffix.
func ExeServiceName(exe string) string {
	if len(exe) > 4 && strings.EqualFold(exe[len(exe)-4:], ".exe") {
		return exe[:len(exe)-4]
	}
	return exe
}
