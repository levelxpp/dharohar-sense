#!/usr/bin/env bash
# Stop everything and wipe local state (Kestrel logs, database tables, run/ dir).
cd "$(dirname "$0")/.."
./scripts/stop-local.sh
rm -rf run
: "${DHAROHAR_DB:=postgres://dharohar:dharohar@127.0.0.1:5433/dharohar?sslmode=disable}"
psql "$DHAROHAR_DB" -q -c "DROP SCHEMA public CASCADE; CREATE SCHEMA public;" && echo "database reset"
