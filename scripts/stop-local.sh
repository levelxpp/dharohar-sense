#!/usr/bin/env bash
# Stop everything started by run-local.sh (the simulator first, so its report is written).
cd "$(dirname "$0")/.."
for name in sim api notifier alerts ingest gateway smsmock mqttd kestrel-2 kestrel-1 kestrel-0; do
  f="run/$name.pid"
  [ -f "$f" ] || continue
  pid=$(cat "$f")
  if kill "$pid" 2>/dev/null; then
    for _ in $(seq 1 50); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
    echo "stopped $name"
  fi
  rm -f "$f"
done
