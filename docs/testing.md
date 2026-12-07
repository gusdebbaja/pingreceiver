# Test it

Work from the cheapest check to the most realistic. Steps 1–4 need a single
machine and no backend.

## 1. Unit and integration tests

```sh
cd receiver/connectiongraphreceiver
make test        # go test -race -cover ./...
make vet         # also vets the Windows build
```

The tests replay a reference host (a database, an app with a connection pool,
same-host traffic, admin noise, UDP, an unattributed socket) through five
snapshots and compare the emitted records with the golden files in
[`internal/graph/testdata`](../receiver/connectiongraphreceiver/internal/graph/testdata).
Those files are also the best reference for the exact output. One test opens
real sockets and checks that both sides of the connection are reported. CI
runs everything on Linux and Windows.

After an intentional change to the output, rewrite the golden files with
`make update-golden` and review the diff.

## 2. Smoke test with the debug exporter

```sh
./_build/otelcol-connectiongraph --config distribution/config/debug.yaml
```

Within a few seconds the log shows one info line for the first cycle:

```
info  connection_graph cycle  {"sockets": 37, "unattributed_sockets": 1, "listeners": 9, "edges": 12, "records": 21, ...}
```

followed by the records themselves. Later cycles log at debug level and only
emit something when an edge appears or closes, or at `report_interval`.

To see a dependency appear and expire, open one while it runs:

```sh
python3 -m http.server 18080 &                                  # a server
python3 -c "import socket,time; s=socket.create_connection(('127.0.0.1',18080)); time.sleep(60)"
```

Within `collection_interval` (10s in `debug.yaml`) you get `network.dependency`
records for both sides (`inbound` for the server, `outbound` for the client,
both `resolved` with the other process named), and the processes' `entity.state`
records gain `listens_on` / `connects_to`. When the client exits, the edge is
reported `closed` after `edge_ttl` (2m here).

On Windows, the same with PowerShell:

```powershell
.\_build\otelcol-connectiongraph.exe --config distribution\config\debug.yaml
Test-NetConnection -ComputerName localhost -Port 445   # any listening port
```

## 3. Compare with what the OS says

The file exporter in `debug.yaml` also writes `./_build/events.jsonl`.
[`tools/edges.sh`](../tools/edges.sh) (needs `jq`) turns it into a table:

```sh
tools/edges.sh _build/events.jsonl
# vm  inbound   python3.13  127.0.0.1  ->  127.0.0.1:18080  3  active
# vm  outbound  python3.13  127.0.0.1  ->  127.0.0.1:18080  3  active
```

Compare it with the socket table, remembering that the receiver folds all
client ports of one process into one edge and drops excluded ports (22, 3389,
5985, 5986 by default):

```sh
sudo ss -tanp state established     # Linux
sudo ss -tlnp                       # listeners
```

```powershell
Get-NetTCPConnection -State Established |
  Group-Object OwningProcess, RemoteAddress, RemotePort | Sort-Object Count -Descending
Get-NetTCPConnection -State Listen | Select LocalAddress, LocalPort, OwningProcess
```

## 4. Check the permissions

Run the agent as an unprivileged user, first without and then with the two
capabilities, and compare `unattributed_sockets` in the first-cycle log line
(Linux, as root, using `setpriv` from util-linux):

```sh
export OTLP_ENDPOINT=http://localhost:4318
# without capabilities: other users' sockets have no process
timeout 15 setpriv --reuid=nobody --regid=nogroup --clear-groups --inh-caps=-all \
  ./_build/otelcol-connectiongraph --config distribution/config/debug.yaml 2>&1 | grep "cycle"
# with CAP_SYS_PTRACE + CAP_DAC_READ_SEARCH: (nearly) everything attributed
timeout 15 setpriv --reuid=nobody --regid=nogroup --clear-groups \
  --inh-caps=-all,+sys_ptrace,+dac_read_search --ambient-caps=+sys_ptrace,+dac_read_search \
  ./_build/otelcol-connectiongraph --config distribution/config/debug.yaml 2>&1 | grep "cycle"
```

On a test VM this went from 19 of 37 sockets unattributed to 1 (a listener in
another network namespace). Without the capabilities the receiver still works:
those edges carry `network.dependency.partial_attribution: true` and no
process, and a warning is logged once at start.

## 5. End to end through OTLP

Start the stand-in backend, then the real pilot config pointed at it:

```sh
./_build/otelcol-connectiongraph --config distribution/config/backend-test.yaml &
OTLP_ENDPOINT=http://localhost:4318 NETWORK_SCOPE_ID=lab-1 \
  ./_build/otelcol-connectiongraph --config distribution/config/linux.yaml
tools/edges.sh _build/backend.jsonl
```

(As a non-root user, change the `file` exporter path in `linux.yaml` or create
`/var/lib/otelcol-connectiongraph` first.) The records in `backend.jsonl` should
carry the resource attributes `host.id`, `host.name`, `os.type`,
`service.name: connection-graph` and `deployment.environment.name`.

To check a config without starting anything:

```sh
OTLP_ENDPOINT=http://x ./_build/otelcol-connectiongraph validate --config distribution/config/linux.yaml
```

## 6. Pilot checks on non-prod hosts

Once installed ([permissions](permissions.md)), for each pilot host:

| Check | How | Target from the design doc |
| --- | --- | --- |
| It runs and attributes sockets | First-cycle log line: `unattributed_sockets` near 0 | — |
| Overhead | `systemctl status` / `top`, Task Manager | < 0.5% of a core, < 40 MB extra RSS |
| Volume | Size of `events.jsonl` per day (it rotates at 50 MB × 3) | Feeds the volume estimate for 10k hosts |
| Coverage | Edges vs BMC Discovery communication links for the same hosts | Gaps are expected for connections shorter than `collection_interval` |
| Churn | Number of `closed` + new edges per hour | Tune `edge_ttl` and `report_interval` |
