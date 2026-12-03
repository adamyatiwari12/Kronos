#!/usr/bin/env bash
# Run a command against an isolated, socket-only PostgreSQL instance.
set -euo pipefail

cluster="$(mktemp -d "${TMPDIR:-/tmp}/kronos-pg.XXXXXX")"
cleanup() {
    pg_ctl -D "$cluster/data" -m fast -w stop >/dev/null 2>&1 || true
    rm -rf -- "$cluster"
}
trap cleanup EXIT

initdb -D "$cluster/data" -U postgres -A trust --no-locale >/dev/null
pg_ctl -D "$cluster/data" -l "$cluster/postgres.log" \
    -o "-c listen_addresses='' -k '$cluster' -p 55432" -w start >/dev/null
export DATABASE_URL="dbname=postgres user=postgres host='$cluster' port=55432"
export KRONOS_TEST_DATABASE_URL="$DATABASE_URL"
"$@"
