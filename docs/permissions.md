# Permissions and installation

The receiver only **reads** the socket table and process metadata. It opens
no listening port (the `health_check` extension binds `localhost:13133`), sends
only to the configured exporter, and never captures packets or payloads.

## What needs privileges, and what happens without them

| Data | Linux source | Windows source | Without privileges |
| --- | --- | --- | --- |
| Socket table (addresses, ports, state) | `/proc/net/tcp{,6}`, `/proc/net/udp{,6}` | `GetExtendedTcpTable` / `GetExtendedUdpTable` | Always works |
| Socket → PID | `/proc/<pid>/fd/*` links | Included in the table | Linux: only the agent user's own sockets get a PID. Windows: works |
| Executable, owner, start time | `/proc/<pid>/{exe,stat,status}` | `OpenProcess` + image name | Linux: name only. Windows: protected and other-session processes have no path |
| `service.name` from `OTEL_SERVICE_NAME` | `/proc/<pid>/environ` (only the two OTel keys are read) | Process environment block | Hint skipped, the next hint is tried |
| Container and pod sockets | `/proc/<pid>/ns/net` and `/proc/<pid>/net/*` | n/a | Linux: only namespaces of the agent user's own processes |
| Container ID, pod UID | `/proc/<pid>/cgroup` | n/a | Works unprivileged |
| `service.name` from the service manager | `/proc/<pid>/cgroup` (systemd unit) | Service Control Manager | Works unprivileged |

Sockets the agent cannot attribute are still reported: the edge carries no
process and `network.dependency.partial_attribution: true`. The first-cycle
log line counts them in `unattributed_sockets`, and a warning is logged once.

## Linux

Grant exactly two capabilities to a dedicated non-root user:

| Capability | Why |
| --- | --- |
| `CAP_SYS_PTRACE` | Read `/proc/<pid>/fd`, `ns/net`, `exe` and `environ` of processes owned by other users (the kernel's "ptrace read" check). It does **not** attach to or stop processes: the receiver never calls `ptrace()` |
| `CAP_DAC_READ_SEARCH` | Traverse `/proc/<pid>` directories regardless of their mode |

No other capability is needed: listing sockets is unprivileged. eBPF
(`CAP_BPF`, `CAP_PERFMON`) and conntrack (`CAP_NET_ADMIN`) belong to later
tiers and are not used.

On Kubernetes, see [kubernetes.md](kubernetes.md): the DaemonSet runs as uid
0 with every capability dropped except these two, because Kubernetes only
grants added capabilities to uid 0.

### Install with systemd

```sh
# on the target host, from a checkout with the built binary
sudo ./distribution/linux/install.sh ./_build/otelcol-connectiongraph
sudoedit /etc/otelcol-connectiongraph/otelcol.env   # OTLP_ENDPOINT, NETWORK_SCOPE_ID, ...
sudo systemctl restart otelcol-connectiongraph
journalctl -u otelcol-connectiongraph -f
```

The script creates the `otelcol` system user and installs:

| File | Content |
| --- | --- |
| `/usr/local/bin/otelcol-connectiongraph` | The binary |
| `/etc/otelcol-connectiongraph/config.yaml` | [`distribution/config/linux.yaml`](../distribution/config/linux.yaml) |
| `/etc/otelcol-connectiongraph/otelcol.env` | [`distribution/linux/otelcol.env`](../distribution/linux/otelcol.env), never overwritten |
| `/etc/systemd/system/otelcol-connectiongraph.service` | [The unit](../distribution/linux/otelcol-connectiongraph.service) |
| `/var/lib/otelcol-connectiongraph/events.jsonl` | Local copy of the output (rotated, 50 MB × 3) |

The capabilities are granted in the unit, not on the binary:

```ini
User=otelcol
AmbientCapabilities=CAP_SYS_PTRACE CAP_DAC_READ_SEARCH
CapabilityBoundingSet=CAP_SYS_PTRACE CAP_DAC_READ_SEARCH
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
MemoryMax=300M
CPUQuota=20%
```

Do not add `ProcSubset=pid` or `ProtectProc=invisible` to the unit: both hide
the `/proc` entries the receiver reads.

Verify on the host:

```sh
grep Cap /proc/$(pidof otelcol-connectiongraph)/status   # CapEff: 0000000000080004
capsh --decode=0000000000080004                           # cap_dac_read_search,cap_sys_ptrace
journalctl -u otelcol-connectiongraph | grep "connection_graph cycle"
```

**SELinux / AppArmor.** On SELinux hosts, the `deny_ptrace` boolean
(`getsebool deny_ptrace`) blocks the ptrace-read check even with the
capability; leave it off, or label the binary with a domain allowed
`sys_ptrace`. AppArmor profiles, if any, need `capability sys_ptrace,
dac_read_search,` and read access to `@{PROC}/**`.

**Running as root** also works and needs no unit changes, but grants far more
than needed. Use it only to rule out a permission problem.

**Containers / Kubernetes** are not covered by this milestone: the receiver
reads the host network namespace only.

## Windows

| Option | Rights | Result |
| --- | --- | --- |
| **LocalSystem** (recommended for the pilot, and how collector services usually run) | Everything below | Full attribution |
| Virtual service account `NT SERVICE\otelcol-connectiongraph` + `SeDebugPrivilege` | Least privilege | Full attribution; needs a GPO or `secpol.msc` change to grant the privilege |
| A plain user account | Can list the TCP/UDP tables and services | Sockets get PIDs, but protected and other-session processes have no executable path or owner |

Listing the socket tables and the services needs no admin rights.
`SeDebugPrivilege` (held by LocalSystem) is what opens protected processes
such as `lsass.exe` or SQL Server to read their image name and owner.

### Install as a service

From an elevated PowerShell in the repo root, with the `.exe` built
([build](build.md)):

```powershell
.\distribution\windows\install-service.ps1 -Binary .\_build\otelcol-connectiongraph.exe `
    -OtlpEndpoint https://otel-gateway.example.internal:4318 -NetworkScopeId dc1-prod-zone-a
```

The script installs the binary in `C:\Program Files\otelcol-connectiongraph`,
the config ([`distribution/config/windows.yaml`](../distribution/config/windows.yaml))
in `C:\ProgramData\otelcol-connectiongraph`, sets the environment variables on
the service, registers the event log source, and starts the service as
LocalSystem with restart-on-failure. Logs go to the Application event log:

```powershell
Get-EventLog -LogName Application -Source otelcol-connectiongraph -Newest 20
Get-Content C:\ProgramData\otelcol-connectiongraph\events.jsonl -Tail 5
```

Windows processes are named in this order: `OTEL_SERVICE_NAME` in the
process environment, then the Windows service it runs (several services
sharing one `svchost.exe` are joined with `+`, e.g. `Dhcp+Dnscache`), then the
executable name.

## Network

| Direction | Port | Purpose |
| --- | --- | --- |
| Outbound | Your OTLP endpoint (4318 for HTTP) | Export |
| Local only | `localhost:13133` | Health check |
| Inbound | none | — |

## What is never collected

- Packets, payloads or any L7 content.
- Command lines.
- The process environment, except `OTEL_SERVICE_NAME` and the `service.name`
  key of `OTEL_RESOURCE_ATTRIBUTES`.
- Reverse DNS of remote addresses.
