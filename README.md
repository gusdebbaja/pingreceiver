# connection_graph receiver

An OpenTelemetry Collector receiver that turns each host's socket table into
horizontal dependency data: process and `network.endpoint` entities with
`listens_on` / `connects_to` relationships, plus one flat `network.dependency`
event per edge. Built out of tree, in the layout of
`opentelemetry-collector-contrib`, so that donating it means moving the
directory rather than rewriting it.

- Component: [`receiver/connectiongraphreceiver`](receiver/connectiongraphreceiver)
  (its own Go module; see its README for the data model and configuration).
- Status: development. First milestone: Linux + Windows, polling only, no eBPF.

## Try it

```sh
# Test
cd receiver/connectiongraphreceiver && make test

# Build a collector with ocb (go.opentelemetry.io/collector/cmd/builder v0.166.0)
ocb --config builder-config.yaml
./_build/otelcol-connectiongraph --config examples/debug.yaml
```

## Assumptions made for the MVP

These answer the design doc's open decisions provisionally. Each can change
without reworking the code.

| Decision | Provisional answer |
| --- | --- |
| Names | Component `connection_graph`, package `connectiongraphreceiver`, `network.dependency.*`, `network.endpoint`, as in the design doc. All emitted names live in `internal/graph/semconv.go` |
| Cross-host stitching in v1 | Backend only. The receiver resolves only same-host edges itself |
| `network.scope.id` | A static label from config (`network_scope_id`), unset by default. No cloud metadata lookups yet |
| Intervals | Defaults from the design doc: 30s collection, 30m heartbeat, 15m edge TTL. No separate prod/non-prod profiles |
| Module path | `github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver` (follows this repository's name) |
| Entity events | Emitted directly with pdata rather than through contrib's `pkg/experimentalmetricmetadata`, which cannot carry relationships yet |
| Metrics output | Not in the MVP (logs only) |
