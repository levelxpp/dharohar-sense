#!/usr/bin/env bash
# Start the whole pipeline on one machine, without Docker.
#
#   KESTREL_BIN=~/Kestrel/build/kestrel-broker HOUSES=2000 ./scripts/run-local.sh
#
# Needs: Go 1.24+, Postgres reachable at $DHAROHAR_DB, and a built Kestrel broker.
# Logs and data go to ./run. Stop everything with ./scripts/stop-local.sh.
set -euo pipefail
cd "$(dirname "$0")/.."

: "${KESTREL_BIN:=../kestrel/build/kestrel-broker}"
: "${HOUSES:=1000}"
: "${INTERVAL:=30s}"
: "${FLOOD:=V04,V11,V14}"
: "${BACKFILL:=70m}"      # devices arrive with 70 min of stored readings, so the forecaster has history
: "${FLOOD_START:=4m}"
: "${DHAROHAR_DB:=postgres://dharohar:dharohar@127.0.0.1:5433/dharohar?sslmode=disable}"
export DHAROHAR_DB

mkdir -p run bin
go build -o bin/ ./cmd/...

start() { # name, command...
  local name=$1; shift
  nohup "$@" >"run/$name.log" 2>&1 &
  echo $! >"run/$name.pid"
  echo "started $name (pid $!)"
}

# Kestrel: a leader and two followers; acks=all waits for 2 in-sync replicas.
# acks=all holds a worker thread until followers confirm, so give the leader more workers
# than concurrent producers (12 gateway partitions + consumers + 2 replica fetchers).
start kestrel-0 "$KESTREL_BIN" --port 9092 --data run/k0 --min-insync 2 --workers 32
sleep 0.5
start kestrel-1 "$KESTREL_BIN" --port 9093 --data run/k1 --broker-id 1 --leader 127.0.0.1:9092
start kestrel-2 "$KESTREL_BIN" --port 9094 --data run/k2 --broker-id 2 --leader 127.0.0.1:9092
sleep 1

start mqttd    bin/mqttd
start smsmock  bin/smsmock --lost-rate 0.02 --fail-rate 0.03
bin/seed --houses "$HOUSES"
start gateway  bin/gateway
start ingest   bin/ingest
start alerts   bin/alerts
start notifier bin/notifier --min-gap 10m
start api      bin/api
sleep 1
start sim      bin/sim --houses "$HOUSES" --interval "$INTERVAL" --flood "$FLOOD" \
  --flood-start "$FLOOD_START" --backfill "$BACKFILL" --buffer 5000 --report run/sim-report.json ${SIM_ARGS:-}

echo
echo "Dashboard: http://localhost:8080   metrics: :9100-:9105/metrics   logs: ./run/*.log"
