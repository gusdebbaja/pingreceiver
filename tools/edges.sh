#!/usr/bin/env bash
# Prints the edges in a file written by the file exporter (OTLP JSON lines),
# one per line: host, direction, process, client -> server, connections, state.
#   tools/edges.sh /var/lib/otelcol-connectiongraph/events.jsonl
set -euo pipefail
jq -r '
  def attrs: map({(.key): (.value | to_entries[0].value)}) | add;
  .resourceLogs[]
  | (.resource.attributes | attrs) as $res
  | .scopeLogs[].logRecords[]
  | select(.eventName == "network.dependency")
  | (.attributes | attrs) as $a
  | [ $res["host.name"],
      $a["network.dependency.direction"],
      ($a["service.name"] // $a["process.executable.name"] // "(no process)"),
      ($a["client.address"] // ""), "->",
      "\($a["server.address"]):\($a["server.port"])",
      $a["network.dependency.connections.current"],
      $a["network.dependency.state"] ]
  | @tsv' "$@" | sort -u
