#!/usr/bin/env bash
# Real broker and sink, with checks independent of the worker's own counters.
# Leaves services running for inspection. Run in a dedicated local lab.
set -euo pipefail
cd "$(dirname "$0")/.."
for bin in docker curl jq; do command -v "$bin" >/dev/null; done
run="smoke$(date +%s)$$"
dc() { docker compose "$@"; }
paused=0
cleanup() {
  if (( paused )); then dc unpause worker || true; fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM
wait_for() {
  local until_time=$((SECONDS + 150))
  until "$@"; do
    if (( SECONDS >= until_time )); then
      echo "Timeout waiting for $1" >&2
      dc ps --all
      dc logs --tail=40 worker
      return 1
    fi
    sleep 3
  done
}
ready() { curl -fs --max-time 3 http://127.0.0.1:9091/readyz >/dev/null; }
grafana() {
  curl -fs --max-time 5 http://127.0.0.1:3000/api/dashboards/uid/relay-stream |
    jq -e '.dashboard.panels | length == 8' >/dev/null
}
scraped() {
  curl -fsG --max-time 5 http://127.0.0.1:9090/api/v1/query \
    --data-urlencode 'query=up{job="relay"}' |
    jq -e '.data.result[0].value[1] == "1"' >/dev/null
}
# Exercise the same data source proxy used by Grafana, not just Prometheus.
panels() {
  local query
  while IFS= read -r query; do
    curl -fsG --max-time 5 http://127.0.0.1:3000/api/datasources/proxy/uid/relay-prom/api/v1/query \
      --data-urlencode "query=$query" |
      jq -e '.status=="success" and (.data.result | length > 0)' >/dev/null || return 1
  done < <(jq -r '.panels[].targets[].expr' deploy/grafana/dashboards/relay.json)
}
rows() {
  local table=$1
  # Shell expansion here belongs to the container.
  # shellcheck disable=SC2016
  dc exec -T clickhouse sh -c \
    'exec clickhouse-client --user relay --password "$CLICKHOUSE_PASSWORD" --query "$1"' \
    sh "SELECT count() FROM default.${table} FINAL WHERE run='${run}'"
}
caught_up() {
  # Offsets must be numeric for all three partitions. A dash is not zero.
  dc exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server kafka:9092 --group relay-v1 --describe |
    awk '$1=="relay-v1" && $2=="relay-audit" && $6=="0" { n++ } END { exit n!=3 }'
}
publish() { dc run --rm --no-deps -T worker publish -run "$run" -n 10000; }
verify() {
  wait_for caught_up
  dc exec -T worker /stream verify -run "$run" -n 10000 -timeout 90s
  [[ "$(rows relay_events)" == 9900 && "$(rows relay_quarantine)" == 100 ]]
}

echo "Starting local stack for run $run"
dc up --build -d
wait_for ready
wait_for grafana
wait_for scraped
dc exec -T prometheus /bin/promtool test rules /etc/prometheus/alerts.test.yml
echo "Pausing worker and publishing 11,000 deliveries"
dc pause worker
paused=1
publish
[[ "$(rows relay_events)" == 0 && "$(rows relay_quarantine)" == 0 ]]

echo "Resuming and checking all 10,000 unique IDs"
dc unpause worker
paused=0
verify
wait_for panels

echo "Restarting worker and replaying the same source IDs"
dc restart worker
wait_for ready
publish
verify
wait_for scraped
echo "PASS $run | 9,900 accepted IDs + 100 quarantined IDs after replay"
echo 'Dashboard: http://127.0.0.1:3000/d/relay-stream'
