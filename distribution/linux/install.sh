#!/usr/bin/env bash
# Installs the pilot agent on a systemd host. Run as root from the repo root
# after building: ./distribution/linux/install.sh [path/to/otelcol-connectiongraph]
set -euo pipefail
BIN=${1:-./_build/otelcol-connectiongraph}
HERE=$(cd "$(dirname "$0")" && pwd)

id otelcol >/dev/null 2>&1 || useradd --system --no-create-home --shell /usr/sbin/nologin otelcol
install -m 0755 "$BIN" /usr/local/bin/otelcol-connectiongraph
install -d -m 0755 /etc/otelcol-connectiongraph
install -m 0644 "$HERE/../config/linux.yaml" /etc/otelcol-connectiongraph/config.yaml
[ -f /etc/otelcol-connectiongraph/otelcol.env ] || install -m 0640 -g otelcol "$HERE/otelcol.env" /etc/otelcol-connectiongraph/otelcol.env
install -m 0644 "$HERE/otelcol-connectiongraph.service" /etc/systemd/system/otelcol-connectiongraph.service

/usr/local/bin/otelcol-connectiongraph validate --config /etc/otelcol-connectiongraph/config.yaml || {
  echo "Config does not validate. Set OTLP_ENDPOINT in /etc/otelcol-connectiongraph/otelcol.env first." >&2
}
systemctl daemon-reload
systemctl enable --now otelcol-connectiongraph
systemctl --no-pager status otelcol-connectiongraph | head -5
echo "Logs: journalctl -u otelcol-connectiongraph -f"
