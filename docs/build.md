# Build your own collector distribution

The receiver is a normal Collector component, so you get it into a binary the
same way as any other: list it in an OpenTelemetry Collector Builder (`ocb`)
manifest and build. The repo ships a manifest for a small pilot agent in
[`distribution/builder-config.yaml`](../distribution/builder-config.yaml).

## 1. Prerequisites

- Go **1.26** or newer (the collector release this is pinned to requires it).
- `ocb` at the **same version as the collector modules**, currently `v0.166.0`.
  Either download the release binary:

  ```sh
  # Linux amd64; other platforms: same release page, matching file name
  curl -fL -o ocb https://github.com/open-telemetry/opentelemetry-collector-releases/releases/download/cmd%2Fbuilder%2Fv0.166.0/ocb_0.166.0_linux_amd64
  chmod +x ocb
  ```

  or build it with Go:

  ```sh
  go install go.opentelemetry.io/collector/cmd/builder@v0.166.0   # installs as "builder"
  ```

## 2. Build the pilot agent

From the repo root:

```sh
git clone https://github.com/gusdebbaja/pingreceiver && cd pingreceiver
ocb --config distribution/builder-config.yaml
./_build/otelcol-connectiongraph components | grep -A1 connection_graph
```

The first build downloads the dependencies and takes a few minutes. The binary
is `./_build/otelcol-connectiongraph`.

For Windows, cross-compile from any OS (pure Go, no cgo):

```sh
GOOS=windows GOARCH=amd64 ocb --config distribution/builder-config.yaml
# -> ./_build/otelcol-connectiongraph.exe
```

What the pilot agent contains:

| Kind | Components | Why |
| --- | --- | --- |
| Receivers | `connection_graph`, `otlp` | The receiver; OTLP only for chaining tests |
| Processors | `memory_limiter`, `resourcedetection`, `resource`, `batch` | Host/cloud attributes, a stream label for Loki, batching |
| Exporters | `otlphttp`, `otlp`, `file`, `debug` | Ship to a gateway or Loki; keep a local copy during the pilot; print while testing |
| Extensions | `health_check` | Liveness on `localhost:13133` |

## 3. Add the receiver to a distribution you already have

If your fleet already builds its own collector, add one entry to your
manifest instead of using this one:

```yaml
receivers:
  - gomod: github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver v0.0.0
    path: /path/to/pingreceiver/receiver/connectiongraphreceiver
```

Rules that avoid most build failures:

- **One release for everything.** All `go.opentelemetry.io/collector/*` and
  contrib modules in the manifest must be on the same release as the
  receiver's [`go.mod`](../receiver/connectiongraphreceiver/go.mod)
  (core `v1.72.0` / `v0.166.0`, contrib `v0.166.0`). If your distribution is on
  another release, bump the receiver's `go.mod` to match (`go get
  go.opentelemetry.io/collector/...@vX && go mod tidy`) and run its tests.
- **`path:` vs a version.** `path:` builds from a local checkout. To fetch it
  from GitHub instead, tag the module (Go submodule tags carry the directory:
  `git tag receiver/connectiongraphreceiver/v0.1.0`) and drop `path:`:

  ```yaml
  - gomod: github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver v0.1.0
  ```

  Until a tag exists, a commit works too:
  `go list -m github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver@main`
  prints a pseudo-version you can paste. The repository must be readable by
  the build machine (public, or `GOPRIVATE=github.com/gusdebbaja/*` with git
  credentials).

## 4. Next

- [Test it](testing.md) on one machine before installing anywhere.
- Install it with the [permissions](permissions.md) it needs.
- See [what arrives in the backend](backend.md).
