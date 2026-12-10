# Run it on Kubernetes (k3s and others)

One agent per node, as a DaemonSet. Each agent reads the node's own socket
table and the socket table of every pod's network namespace on that node, so
you get:

| Connection | What you see |
| --- | --- |
| Pod to pod, same node | Both edges (client and server), each `resolved` with the peer process |
| Pod to pod, other node | The client's outbound edge on one node, the server's inbound edge on the other. They join on the server pod's `network.endpoint` (pod IP and port) |
| Pod to node, node to pod | Like same node: both edges, `resolved` |
| Pod to an external host | The pod's outbound edge to `host:port`. If that host runs the agent too, its `listens_on` endpoint joins it. That host sees the node IP as client, because pod egress is masqueraded |
| External client to a pod | The pod's inbound edge. The client's own edge points at the NodePort, LoadBalancer or ingress address (see limitations) |
| Pod to a Service ClusterIP | The client's outbound edge to `cluster-ip:port` (see limitations) |

Every record about a pod process sits on a resource with `k8s.pod.uid`,
`k8s.pod.ip` and `container.id`. The `k8sattributes` processor adds
`k8s.namespace.name`, `k8s.pod.name`, `k8s.deployment.name` and so on.

## What is in `distribution/kubernetes`

| File | |
| --- | --- |
| `namespace.yaml` | Namespace `connection-graph`, Pod Security level `privileged` (needed for `hostPID`, `hostNetwork` and added capabilities) |
| `rbac.yaml` | ServiceAccount, and a read-only ClusterRole on pods, namespaces, nodes, replicasets and jobs for `k8sattributes`. The receiver itself never calls the API |
| `daemonset.yaml` | The agent: `hostPID`, `hostNetwork`, uid 0 with every capability dropped except `SYS_PTRACE` and `DAC_READ_SEARCH`, read-only root filesystem, node's `/etc/machine-id` mounted read-only, tolerates every taint |
| `config.yaml` | Collector config, loaded into a ConfigMap: receiver, `resourcedetection`, `k8sattributes`, `resource`, `batch`, `otlphttp` |
| `kustomization.yaml` | Ties it together; set the image tag here |
| `Dockerfile` | Builds the image from the repository root with ocb |

Why each privilege:

- `hostPID`: the agent sees every process in `/proc`, and through
  `/proc/<pid>/net` the socket tables of every pod's namespace. It reads them
  without entering the namespace (no `setns`, no `CAP_SYS_ADMIN`).
- `hostNetwork`: `/proc/self/net` is the node's own table, `host.name` is the
  node name, and the node's addresses are the agent's own.
- `SYS_PTRACE`: the kernel's "ptrace read" check guards `/proc/<pid>/fd`,
  `/proc/<pid>/ns/net` and `environ`. The receiver never calls `ptrace()`.
- `DAC_READ_SEARCH`: traverse `/proc/<pid>` whatever its mode.
- uid 0: Kubernetes only grants added capabilities to uid 0 (there are no
  ambient capabilities for other users). Everything else is dropped.
- `/etc/machine-id`: `host.id` becomes the node's machine ID, the same value
  an agent installed directly on a VM reports, so nodes and VMs share one
  `host.id` scheme.

## Install

1. **Image.** Once this is merged, CI publishes
   `ghcr.io/gusdebbaja/otelcol-connectiongraph:latest` (and `:sha-<commit>`).
   GitHub packages start private: either make the package public, or add an
   `imagePullSecrets` entry with a token that has `read:packages`.

   To test before that, build it yourself and import it into k3s on every
   node:

   ```sh
   docker buildx build -f distribution/kubernetes/Dockerfile \
     --platform linux/amd64 -t otelcol-connectiongraph:dev --load .
   docker save otelcol-connectiongraph:dev | sudo k3s ctr images import -
   ```

   Then set `newName: otelcol-connectiongraph` and `newTag: dev` in
   `kustomization.yaml`. Use `--platform linux/arm64` for ARM nodes.

2. **Where to send it.** Set `OTLP_ENDPOINT` in `daemonset.yaml`: Loki 3's
   OTLP endpoint (`http://loki.monitoring:3100/otlp`) or an OTel gateway.
   Set `NETWORK_SCOPE_ID` when several clusters reuse the same pod CIDR
   (k3s defaults to `10.42.0.0/16` everywhere).

3. **Apply.**

   ```sh
   kubectl apply -k distribution/kubernetes
   kubectl -n connection-graph rollout status ds/connection-graph
   ```

## Check it works

The first cycle is logged at info on each node:

```sh
kubectl -n connection-graph logs ds/connection-graph | grep 'connection_graph cycle'
```

```text
connection_graph cycle {"sockets": 412, "network_namespaces": 23, "unattributed_sockets": 0, "listeners": 61, "edges": 48, ...}
```

- `network_namespaces` should be about the number of pods on the node that do
  not use `hostNetwork`. `0` means the agent cannot read other processes'
  `/proc/<pid>/ns/net`: check `hostPID` and the `SYS_PTRACE` capability.
- `unattributed_sockets` should be near 0. A high number means the agent
  cannot read `/proc/<pid>/fd` of other users.

To see the records themselves, add a `debug` exporter (`verbosity: detailed`)
to the pipeline for a few minutes. A pod process looks like:

```text
Resource attributes:
     -> host.id: Str(3f0c…)             # the node's machine ID
     -> host.name: Str(k3s-node-2)
     -> container.id: Str(9b1e…)
     -> k8s.pod.uid: Str(0d1e2f3a-…)
     -> k8s.pod.ip: Str(10.42.1.17)
     -> k8s.namespace.name: Str(shop)    # from k8sattributes
     -> k8s.pod.name: Str(orders-7c9d…)
     -> k8s.deployment.name: Str(orders)
LogRecord #0
EventName: network.dependency
     -> network.dependency.direction: Str(outbound)
     -> process.executable.name: Str(java)
     -> server.address: Str(10.42.2.9)
     -> server.port: Int(5432)
     -> network.dependency.resolution: Str(unresolved)   # the server is on another node
```

## k3s notes

- Both containerd cgroup layouts are understood (the cgroupfs and the
  systemd driver, whichever your k3s uses), on cgroup v1 and v2.
- Processes of `hostNetwork` pods (svclb, some CNI and monitoring agents) live
  in the node's namespace. They still get `k8s.pod.uid` and `container.id`,
  but no `k8s.pod.ip`.
- Node interfaces such as `cni0` and `flannel.1` have addresses too: a node
  process listening on a wildcard address gets an endpoint on each of them.
- Traefik is reached through svclb (klipper-lb) iptables rules, which is a
  DNAT like a NodePort: external clients' edges point at the node address.

## Limitations

- **Services and NodePorts.** The socket tables keep the address the client
  dialed. A connection to a ClusterIP, NodePort or LoadBalancer address is
  DNATed by kube-proxy to a pod, and that translation is only in conntrack. So
  the client's edge points at the Service address and does not join the
  backend pod's endpoint by itself. Backends can map ClusterIPs to Services,
  and the receiver will resolve them from conntrack in a later version.
- **Short-lived pods and connections** between two 30 s snapshots are missed,
  as on hosts.
- **Cost.** Every cycle walks `/proc/<pid>/fd` of every process on the node,
  as on hosts. The DaemonSet asks for 50m CPU and 64 MiB; watch it on busy
  nodes.
