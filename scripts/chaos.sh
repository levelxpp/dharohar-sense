#!/usr/bin/env bash
# Chaos suite: run against a stack started by run-local.sh, then verify with the checker.
#
#   ./scripts/chaos.sh            # all scenarios, ~6 minutes
#
# Each scenario kills a component with SIGKILL (no graceful shutdown) and brings it back.
# At the end the simulator is stopped and cmd/checker compares what devices generated
# with what reached the database, and what alerts were sent.
set -uo pipefail
cd "$(dirname "$0")/.."
: "${KESTREL_BIN:=../kestrel/build/kestrel-broker}"

restart() { # name, command...   (SIGKILL then start again)
  local name=$1; shift
  if [ -f "run/$name.pid" ]; then kill -9 "$(cat "run/$name.pid")" 2>/dev/null; fi
  sleep "${DOWN:-2}"
  nohup "$@" >>"run/$name.log" 2>&1 &
  echo $! >"run/$name.pid"
}
say() { printf '\n[%s] %s\n' "$(date +%T)" "$*"; }

say "1/6 ingest worker killed every 20 s, 6 times"
for _ in 1 2 3 4 5 6; do sleep 20; restart ingest bin/ingest; done

say "2/6 alert engine killed 3 times (restores its snapshot, replays the rest)"
for _ in 1 2 3; do sleep 25; restart alerts bin/alerts; done

say "3/6 notifier killed while sending, 3 times"
for _ in 1 2 3; do sleep 15; DOWN=1 restart notifier bin/notifier --min-gap 10m; done

say "4/6 gateway killed 3 times (MQTT persistent session redelivers unacked readings)"
for _ in 1 2 3; do sleep 20; restart gateway bin/gateway; done

say "5/6 both Kestrel followers down for 30 s (acks=all cannot be met: backpressure)"
sleep 10
kill -9 "$(cat run/kestrel-1.pid)" "$(cat run/kestrel-2.pid)" 2>/dev/null
sleep 30
nohup "$KESTREL_BIN" --port 9093 --data run/k1 --broker-id 1 --leader 127.0.0.1:9092 >>run/kestrel-1.log 2>&1 & echo $! >run/kestrel-1.pid
nohup "$KESTREL_BIN" --port 9094 --data run/k2 --broker-id 2 --leader 127.0.0.1:9092 >>run/kestrel-2.log 2>&1 & echo $! >run/kestrel-2.pid

say "6/6 Kestrel leader killed for 20 s and restarted (Kestrel failover is manual)"
sleep 30
DOWN=20 restart kestrel-0 "$KESTREL_BIN" --port 9092 --data run/k0 --min-insync 2 --workers 32

say "letting the pipeline recover for 90 s"
sleep 90
say "stopping the simulator (writes its report)"
kill "$(cat run/sim.pid)"; sleep 3
bin/checker --report run/sim-report.json --settle 45s
