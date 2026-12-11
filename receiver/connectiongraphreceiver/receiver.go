// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package connectiongraphreceiver // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver"

import (
	"context"
	"net"
	"net/netip"
	"os"
	"sync"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.uber.org/zap"

	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/graph"
	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/metadata"
	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/process"
	"github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/socket"
)

// deps are the receiver's outside dependencies, replaced by fakes in tests.
type deps struct {
	lister    socket.Lister
	resolver  process.Resolver
	hostAddrs graph.HostAddrsFunc
	hostID    func(context.Context) (string, error)
	hostName  func() (string, error)
	ephemeral func() socket.PortRange
	now       func() time.Time
	selfPID   int32
}

func defaultDeps(cfg *Config) deps {
	return deps{
		lister:    socket.NewDefaultLister(socket.ListerOptions{AllNetworkNamespaces: cfg.NetworkNamespaces != NetworkNamespacesHost}),
		resolver:  process.NewGopsutilResolver(cfg.ServiceNameHints, 10*cfg.CollectionInterval),
		hostAddrs: interfaceAddrs,
		hostID:    machineID,
		hostName:  os.Hostname,
		ephemeral: socket.DefaultEphemeralRange,
		now:       time.Now,
		selfPID:   int32(os.Getpid()),
	}
}

// machineID returns host.id exactly as the resourcedetection processor's
// system detector does (the OpenTelemetry Go SDK host ID detector:
// /etc/machine-id on Linux, MachineGuid on Windows), so that the host.id
// inside entity IDs matches the one on the rest of the host's telemetry.
func machineID(ctx context.Context) (string, error) {
	res, err := resource.New(ctx, resource.WithHostID())
	if err != nil {
		return "", err
	}
	for _, kv := range res.Attributes() {
		if kv.Key == "host.id" {
			return kv.Value.AsString(), nil
		}
	}
	return "", nil
}

func interfaceAddrs() ([]netip.Addr, error) {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return nil, err
	}
	out := make([]netip.Addr, 0, len(addrs))
	for _, a := range addrs {
		if p, err := netip.ParsePrefix(a.String()); err == nil {
			out = append(out, p.Addr())
		}
	}
	return out, nil
}

type connectionGraphReceiver struct {
	cfg      *Config
	settings receiver.Settings
	next     consumer.Logs
	deps     deps

	graph    *graph.Graph
	hostID   string
	hostName string

	cycles int

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func newReceiver(set receiver.Settings, cfg *Config, next consumer.Logs, d deps) (*connectionGraphReceiver, error) {
	return &connectionGraphReceiver{cfg: cfg, settings: set, next: next, deps: d}, nil
}

func (r *connectionGraphReceiver) Start(ctx context.Context, _ component.Host) error {
	logger := r.settings.Logger
	r.hostID = r.cfg.HostID
	if r.hostID == "" {
		id, err := r.deps.hostID(ctx)
		if err != nil || id == "" {
			logger.Warn("cannot detect host.id, falling back to host name; set host_id to match resourcedetection", zap.Error(err))
		}
		r.hostID = id
	}
	if name, err := r.deps.hostName(); err == nil {
		r.hostName = name
	}
	if r.hostID == "" {
		r.hostID = r.hostName
	}

	ephemeral := r.deps.ephemeral()
	if r.cfg.EphemeralPortRange != "" {
		ephemeral, _ = parsePortRange(r.cfg.EphemeralPortRange) // validated in Config.Validate
	}
	opts := graph.Options{
		HostID:           r.hostID,
		NetworkScopeID:   r.cfg.NetworkScopeID,
		IncludeLoopback:  r.cfg.IncludeLoopback,
		ExcludePorts:     r.cfg.Exclude.Ports,
		ExcludeProcesses: r.cfg.Exclude.Processes,
		EdgeTTL:          r.cfg.EdgeTTL,
		ReportInterval:   r.cfg.ReportInterval,
		MaxEdges:         r.cfg.MaxEdges,
		EphemeralRange:   ephemeral,
		EntityEvents:     r.cfg.Outputs.EntityEvents,
		EdgeEvents:       r.cfg.Outputs.EdgeEvents,
	}
	if r.cfg.Exclude.Self {
		opts.ExcludePIDs = []int32{r.deps.selfPID}
	}
	r.graph = graph.New(opts, r.deps.resolver, r.deps.hostAddrs, logger)

	runCtx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	r.wg.Add(1)
	go r.run(runCtx)
	return nil
}

func (r *connectionGraphReceiver) run(ctx context.Context) {
	defer r.wg.Done()
	ticker := time.NewTicker(r.cfg.CollectionInterval)
	defer ticker.Stop()
	r.collect(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.collect(ctx)
		}
	}
}

// collect runs one cycle: snapshot, fold into the graph, emit.
func (r *connectionGraphReceiver) collect(ctx context.Context) {
	logger := r.settings.Logger
	start := r.deps.now()
	snap, err := r.deps.lister.List(ctx)
	if err != nil {
		// Keep the graph: edges simply age towards their TTL.
		logger.Error("cannot list sockets", zap.Error(err))
		return
	}
	b := newLogsBuilder(r.hostID, r.hostName, r.settings.BuildInfo.Version)
	st := r.graph.Collect(ctx, start, snap, b.records)
	logs := b.logs
	r.cycles++
	level := zap.DebugLevel
	if r.cycles == 1 {
		// The first cycle is logged at info so an operator can check the
		// receiver works without turning on debug logs.
		level = zap.InfoLevel
	}
	logger.Log(level, "connection_graph cycle",
		zap.Int("sockets", st.Sockets),
		zap.Int("network_namespaces", st.Namespaces),
		zap.Int("unattributed_sockets", st.Unattributed),
		zap.Int("listeners", st.Listeners),
		zap.Int("edges", st.Edges),
		zap.Int("dropped_edges", st.DroppedEdges),
		zap.Int("resolve_errors", st.ResolveErrors),
		zap.Int("records", logs.LogRecordCount()),
		zap.Duration("duration", r.deps.now().Sub(start)),
	)
	if r.cycles == 1 && st.Unattributed > 0 {
		logger.Warn("some sockets could not be mapped to a process; grant the permissions listed in the README for full attribution",
			zap.Int("unattributed_sockets", st.Unattributed), zap.Int("resolve_errors", st.ResolveErrors))
	}
	if logs.LogRecordCount() == 0 {
		return
	}
	if err := r.next.ConsumeLogs(ctx, logs); err != nil {
		logger.Error("cannot send logs", zap.Error(err))
	}
}

// logsBuilder puts each workload's records in a resource of its own: the
// host's, or a container's or pod's, carrying container.id, k8s.pod.uid and
// k8s.pod.ip so that the k8sattributes processor can add pod, namespace and
// workload names.
type logsBuilder struct {
	logs                      plog.Logs
	hostID, hostName, version string
	slices                    map[graph.Workload]plog.LogRecordSlice
}

func newLogsBuilder(hostID, hostName, version string) *logsBuilder {
	b := &logsBuilder{
		logs: plog.NewLogs(), hostID: hostID, hostName: hostName, version: version,
		slices: map[graph.Workload]plog.LogRecordSlice{},
	}
	b.records(graph.Workload{}) // the host's resource comes first
	return b
}

func (b *logsBuilder) records(w graph.Workload) plog.LogRecordSlice {
	if s, ok := b.slices[w]; ok {
		return s
	}
	rl := b.logs.ResourceLogs().AppendEmpty()
	res := rl.Resource().Attributes()
	res.PutStr("host.id", b.hostID)
	if b.hostName != "" {
		res.PutStr("host.name", b.hostName)
	}
	putNonEmpty(res, "container.id", w.ContainerID)
	putNonEmpty(res, "k8s.pod.uid", w.PodUID)
	putNonEmpty(res, graph.AttrK8sPodIP, w.PodIP)
	sl := rl.ScopeLogs().AppendEmpty()
	sl.Scope().SetName(metadata.ScopeName)
	sl.Scope().SetVersion(b.version)
	s := sl.LogRecords()
	b.slices[w] = s
	return s
}

func putNonEmpty(m pcommon.Map, k, v string) {
	if v != "" {
		m.PutStr(k, v)
	}
}

func (r *connectionGraphReceiver) Shutdown(context.Context) error {
	if r.cancel != nil {
		r.cancel()
	}
	r.wg.Wait()
	return nil
}
