# What to expect in the observability backend

Everything arrives as **log records** (OTLP logs). There are no metrics in
this milestone. Each record has an `EventName` and its data in attributes. The
body is empty.

## The records

| `EventName` | Kind | When | Volume per host |
| --- | --- | --- | --- |
| `network.dependency` | One per edge (a process ↔ a server endpoint) | New edge, closed edge, and every `report_interval` | ≈ number of edges |
| `entity.state`, `entity.type: process` | One per process that listens or connects | Its relationships change, and every `report_interval` | ≈ number of networked processes |
| `entity.state`, `entity.type: network.endpoint` | One per address:port a process listens on | A listener appears, and every `report_interval` | ≈ listeners × host addresses |
| `entity.delete` | A process or endpoint is gone | Once | Small |

On a quiet host nothing is sent between heartbeats. On a small test VM one
full report was 14 records and about 13 KB of OTLP JSON before compression
(≈ 0.9 KB per record).

The resource of every record (with the pilot configs) carries:

```yaml
host.id: 4a7c3e0d9b1f4c2e8d6a5b3c1e0f9a8b   # /etc/machine-id or MachineGuid
host.name: app03
os.type: linux
service.name: connection-graph              # the emitter, set by the resource processor
deployment.environment.name: pilot
# + cloud.* attributes if you enable those resourcedetection detectors
```

### `network.dependency`: the flat, query-friendly record

Client side, on `app03` (the Java order service holds 12 pooled connections
to PostgreSQL on another host):

```yaml
EventName: network.dependency
network.dependency.direction: outbound
network.dependency.state: active            # closed on the final record
network.transport: tcp
network.type: ipv4
process.pid: 8812
process.creation.time: 2026-12-01T03:00:41Z
process.executable.name: java
service.name: order-service                 # this process, not the emitter
service.name.source: otel_env               # otel_env | systemd_unit | windows_service | exe
client.address: 10.20.1.33
server.address: 10.20.4.17
server.port: 5432
network.scope.id: dc1-prod-zone-a
network.dependency.connections.current: 12  # ESTABLISHED in the last snapshot
network.dependency.connections.pending: 0   # SYN_SENT: a failing or slow dependency
network.dependency.first_seen: 2026-12-01T03:01:02Z
network.dependency.last_seen: 2026-12-06T10:30:00Z
network.dependency.resolution: unresolved   # the other end is on another host
```

Server side, on `db01` (the same traffic, seen by PostgreSQL):

```yaml
EventName: network.dependency
network.dependency.direction: inbound
process.executable.name: postgres
service.name: postgresql
service.name.source: systemd_unit
client.address: 10.20.1.33                  # one inbound edge per client address
server.address: 10.20.4.17
server.port: 5432
network.dependency.connections.current: 12
# ... same fields as above
```

Both ends on the same host (an app and its local database, or a sidecar):
`network.dependency.resolution: resolved`, plus `server.process.pid`,
`server.process.executable.name`, `server.service.name` on the client's record
(or `client.process.*` on the server's).

When the receiver cannot map a socket to a process (missing permissions), the
process fields are absent and `network.dependency.partial_attribution: true`.

### Entity events: the graph

Server process on `db01`:

```yaml
EventName: entity.state
entity.type: process
entity.id: { host.id: 9f2e..., process.pid: "1432", process.creation.time: 2026-11-02T07:12:09Z }
entity.description:
  process.executable.name: postgres
  process.executable.path: /usr/lib/postgresql/16/bin/postgres
  process.owner: postgres
  service.name: postgresql
  service.name.source: systemd_unit
entity.report.interval: 1800
entity.relationships:
  - { relationship.type: runs_on,    entity.type: host,             entity.id: { host.id: 9f2e... } }
  - { relationship.type: listens_on, entity.type: network.endpoint, entity.id: { network.transport: tcp, server.address: 10.20.4.17, server.port: "5432", network.scope.id: dc1-prod-zone-a } }
```

The Java process on `app03` has the same shape with
`relationship.type: connects_to` and the **same `network.endpoint` id**. That
shared id is the join: no lookup table or CMDB is needed.

`entity.id` values are strings, as the entity events spec requires. The exact
output for a reference host is in
[`cycle1_initial.yaml`](../receiver/connectiongraphreceiver/internal/graph/testdata/cycle1_initial.yaml).

## How the two sides join

```
app03: network.dependency outbound  server.address=10.20.4.17 server.port=5432 network.scope.id=dc1-prod-zone-a
                                                     │ same key │
db01:  network.dependency inbound   server.address=10.20.4.17 server.port=5432 network.scope.id=dc1-prod-zone-a
```

Join outbound records to inbound records on `(network.transport,
server.address, server.port, network.scope.id)` to get client service →
server service. An outbound edge with no inbound match is a dependency on
something without an agent: a managed database, a load balancer VIP, an
external API.

`host.id` is the key to the rest of the host's telemetry (host metrics, logs).
It matches `resourcedetection`'s system detector. If your fleet uses the cloud
detectors' `host.id` instead (the EC2 instance ID, for example), set
`HOST_ID` to that value so entity IDs and resources agree.

## Loki (via native OTLP)

> These queries follow the documented field mapping but have not been run
> against a live instance yet. Check one event first and adjust field names.

Point `otlphttp` at `http://<loki>:3100/otlp`. Loki indexes `service.name` as
the stream label `service_name` and keeps everything else as structured
metadata with dots turned into underscores (`server.address` →
`server_address`, nested maps flattened: `entity.id.server.port` →
`entity_id_server_port`). Select the stream with
`{service_name="connection-graph"}`.

Current outbound dependencies of one host:

```logql
{service_name="connection-graph"}
  | network_dependency_direction="outbound" | host_name="app03"
  | keep process_executable_name, service_name, server_address, server_port, network_dependency_connections_current
```

Dependency table for the last hour (one row per edge, max connection count):

```logql
max by (host_name, process_service_name, server_address, server_port) (
  max_over_time(
    {service_name="connection-graph"}
      | network_dependency_direction="outbound"
      | label_format process_service_name="{{ or .service_name .process_executable_name }}"
      | unwrap network_dependency_connections_current [1h]))
```

Note that the stream label `service_name` (the emitter) and the record's own
`service.name` attribute collide after the dot-to-underscore conversion. If
the record's value is hidden in your Loki version, query by
`process_executable_name`, or rename the resource attribute in the agent
config (for example `service.namespace: connection-graph`) and select on that.

New dependencies (the first record of an edge has `first_seen == last_seen`):

```logql
{service_name="connection-graph"}
  | network_dependency_state="active"
  | label_format is_new=`{{ if eq .network_dependency_first_seen .network_dependency_last_seen }}true{{ end }}`
  | is_new="true"
```

Lost dependencies:

```logql
{service_name="connection-graph"} | network_dependency_state="closed"
```

Listeners per host (server inventory):

```logql
{service_name="connection-graph"} | entity_type="network.endpoint"
  | keep entity_description_host_id, entity_id_server_address, entity_id_server_port, entity_id_network_transport
```

For a **Grafana Node Graph** panel, query the dependency table above as a
table, then use transformations to add `source` (the client host or service),
`target` (`server_address:server_port`, or the server service after joining
the inbound query on that key) and `id` fields.

## Splunk (via the gateway's `splunk_hec` exporter)

> These queries follow the documented field mapping but have not been run
> against a live instance yet. Check one event first and adjust field names.

Send the agent's OTLP to your gateway and export from there with `splunk_hec`
into a dedicated index (here `otel_topology`). The HEC exporter maps
`host.name` to the event's `host` and turns attributes into indexed fields
with their dotted names. Check one event first: how nested maps such as
`entity.id` are flattened depends on the exporter's settings.

All dependencies seen in the last day, one row per edge:

```spl
index=otel_topology "network.dependency.direction"=outbound
| eval client_service=coalesce('service.name', 'process.executable.name')
| stats max("network.dependency.connections.current") as max_conns
        min("network.dependency.first_seen") as first_seen
        max("network.dependency.last_seen") as last_seen
        by host client_service "server.address" "server.port" "network.scope.id"
```

Client → server, joined on the endpoint key:

```spl
index=otel_topology "network.dependency.direction"=outbound
| eval client_service=coalesce('service.name', 'process.executable.name')
| stats max("network.dependency.connections.current") as conns
        by host client_service "server.address" "server.port" "network.scope.id"
| rename host as client_host
| join type=left "server.address" "server.port" "network.scope.id"
    [ search index=otel_topology "network.dependency.direction"=inbound
      | eval server_service=coalesce('service.name', 'process.executable.name')
      | stats latest(host) as server_host latest(server_service) as server_service
              by "server.address" "server.port" "network.scope.id" ]
| fillnull value="(no agent)" server_host server_service
| table client_host client_service server_host server_service "server.address" "server.port" conns
```

New dependencies (alert):

```spl
index=otel_topology "network.dependency.state"=active
| where 'network.dependency.first_seen'='network.dependency.last_seen'
| table _time host service.name process.executable.name server.address server.port
```

Lost dependencies (alert; worth suppressing when the client process itself is
gone):

```spl
index=otel_topology "network.dependency.state"=closed
| table _time host service.name process.executable.name server.address server.port network.dependency.last_seen
```

Hosts with missing permissions:

```spl
index=otel_topology "network.dependency.partial_attribution"=true | stats count by host
```

These feed the `dependency_edges` KV store and ITSI service dependencies
described in the design doc.

## Things that look wrong but are expected

| You see | Why |
| --- | --- |
| A dependency is missing | It opened and closed between two snapshots (polling, `collection_interval`). Steady connection pools are always caught |
| The same edge keeps arriving | Heartbeat every `report_interval` (30m by default). Deduplicate on the edge key, or keep the latest |
| `connections.current: 0` on an active edge | It was quiet in the last snapshot but is still within `edge_ttl` |
| Edges to a VIP or load balancer, not to the backends | The client only sees the VIP; it stays `unresolved` |
| Two process entities with the same PID | The process restarted: identity includes `process.creation.time`, the old one expires after `edge_ttl` |
| No SSH/RDP/WinRM edges | Ports 22, 3389, 5985, 5986 are excluded by default |
