#!/usr/bin/env bash
# Exercise both sink failure modes in an isolated Compose project.
set -euo pipefail
[[ -z "${DOCKER_HOST:-}" ]] || { echo "Select a local Docker context" >&2; exit 1; }
cd "$(dirname "$0")/.."
context=$(docker context show)
endpoint=$(docker context inspect "$context" --format '{{.Endpoints.docker.Host}}')
[[ "$endpoint" == unix://* ]] || { echo "Use a local Unix socket" >&2; exit 1; }
scratch=$(mktemp -d)
project="relaydrill$(date +%s)$$"
printf 'services:\n  worker:\n    restart: "no"\n' > "$scratch/override.yaml"
dc() { docker --context "$context" compose -p "$project" -f compose.yaml -f "$scratch/override.yaml" "$@"; }
cleanup() {
  dc unpause clickhouse >/dev/null 2>&1 || true
  dc down -v
  rm -f "$scratch/override.yaml"
  rmdir "$scratch"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
stream() { dc run --rm --no-deps -T worker "$@"; }
sql() {
  # Let the container expand its own credentials.
  # shellcheck disable=SC2016
  dc exec -T clickhouse sh -c \
    'exec clickhouse-client --user relay --password "$CLICKHOUSE_PASSWORD" --query "$1"' sh "$1"
}
probe() { curl --noproxy '*' -sS --max-time 5 "http://127.0.0.1:9091/$1" "${@:2}"; }
metric() { probe metrics | awk -v name="$1" '$1==name { print $2 }'; }
ready() { probe readyz -f >/dev/null 2>&1; }
until_ok() {
  local end=$((SECONDS + 90))
  until "$@"; do
    if (( SECONDS >= end )); then dc logs --tail 30 worker; return 1; fi
    sleep 0.5
  done
}

dc up -d --build worker
until_ok ready
stream publish -run warmup -n 100
stream verify -run warmup -n 100
warmed_up() { [[ $(metric relay_committed_batches_total) -gt 0 ]]; }
until_ok warmed_up
before=$(metric relay_committed_batches_total)

# 1. Stall ClickHouse until the worker reports a write retry.
dc pause clickhouse
stream publish -run outage -n 10000
[[ "$(probe readyz -o /dev/null -w '%{http_code}')" == 503 ]]
probe healthz -f
retried() { [[ $(metric relay_retries_total) -ge 1 ]]; }
until_ok retried
[[ "$(metric relay_committed_batches_total)" == "$before" ]]
dc unpause clickhouse
until_ok ready
stream verify -run outage -n 10000

# 2. Force a failure between the two writes.
sql 'RENAME TABLE default.relay_quarantine TO default.relay_quarantine_paused'
stream publish -run partial -n 1000
exited() { [[ -n "$(dc ps --all --status exited -q worker)" ]]; }
until_ok exited
dc logs worker | grep 'offsets left uncommitted'
valid=$(sql "SELECT count() FROM default.relay_events FINAL WHERE run='partial'")
echo "Accepted IDs visible before commit: $valid"
[[ "$valid" -gt 0 ]]
[[ $(sql "SELECT count() FROM default.relay_quarantine_paused FINAL WHERE run='partial'") == 0 ]]
sql 'RENAME TABLE default.relay_quarantine_paused TO default.relay_quarantine'
dc start worker
until_ok ready
stream verify -run partial -n 1000
