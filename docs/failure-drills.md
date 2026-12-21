# What happens when storage fails?

Relay writes the accepted rows, writes any quarantine rows, then commits the Kafka offsets. What happens if the first write succeeds but the second fails? These drills test that boundary and a temporary stall.

## Observed results

I ran each drill on its own local Linux installation with the Go worker, Apache Kafka 4.1.2 in KRaft mode (one broker, three partitions, replication factor one) and ClickHouse 25.3.6.56. Each run started with a separate 100-ID warmup. The figures below exclude that warmup.

| Fault | During the fault | After recovery |
| --- | --- | --- |
| ClickHouse process suspended for 8.265 seconds | Published 11,000 deliveries for 10,000 IDs. Readiness returned 503, liveness stayed up, one write retry occurred and the committed batch count did not advance. | Readiness returned 200. Verification found 9,900 accepted IDs, 100 quarantined, zero missing and zero unexpected. |
| Quarantine table temporarily renamed | Published 1,100 deliveries for 1,000 IDs. All 990 valid IDs were visible, but no rejected IDs were stored. The worker retried after 250 ms, 500 ms, 1 s and 2 s, then exited without committing the failed batch. | After restoring the table and restarting the same consumer group, all 1,100 deliveries replayed. Verification found 990 accepted IDs, 10 quarantined, zero missing and zero unexpected. |

In the first run, verification finished about 550 ms after resuming ClickHouse. That interval includes a 500 ms polling loop. It is one observation, not a latency target. The number of rows visible before a crash depends on batch boundaries.

## Repeat locally with Docker Compose

The following Bash commands adapt the native process tests to the [Compose stack](../compose.yaml). Docker pause replaces the process suspension. The temporary override disables automatic worker restarts so you can inspect the partial write before the worker recreates the missing table.

Run the whole block from the repository root with Docker Compose v2, curl and an available local port 9091. Use only a disposable local Docker engine. The script creates a unique project with fresh volumes and removes **only that project and its volumes** on exit. It does not connect to a pre-existing Kafka or ClickHouse server.

```bash
bash <<'DRILLS'
set -euo pipefail
[[ -z "${DOCKER_HOST:-}" ]] || { echo "Select a local Docker context" >&2; exit 1; }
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
sql "SELECT count() FROM default.relay_events FINAL WHERE run='partial'"
sql "SELECT count() FROM default.relay_quarantine_paused FINAL WHERE run='partial'"
sql 'RENAME TABLE default.relay_quarantine_paused TO default.relay_quarantine'
dc start worker
until_ok ready
stream verify -run partial -n 1000
DRILLS
```

The verifier compares the expected ID and destination for **every** event with the logical rows returned by ClickHouse `FINAL`. Physical duplicate rows may still exist before merges. This demonstrates at-least-once delivery and logical deduplication for immutable fixtures. It does not establish atomicity across tables, protection against broker disk loss or safe handling of conflicting payloads for one ID.
