# Running the streaming lab

The stack runs a real Kafka broker, ClickHouse database, Go worker, Prometheus and Grafana. It is separate from the public browser demo. A single broker and one database replica make local recovery experiments practical. Losing the host or its volumes can still lose data.

## First run

Use a recent Docker Engine or Docker Desktop with Linux containers, Compose v2, Bash, curl and jq. Allow about 4 GB of Docker memory. Run from the repository root. The first build pulls images and Go dependencies.

```bash
bash scripts/stack-smoke.sh
```

The script starts the stack and checks the following sequence.

1. Wait for worker readiness, a successful scrape and the provisioned Grafana dashboard. Run the alert rule tests.
2. Pause the worker, then publish 11,000 Kafka deliveries for a new run. Check that neither ClickHouse table has rows for this run.
3. Resume, wait for all three partition lags to reach zero, check the full ID set, count the two tables independently and query all eight Grafana panels.
4. Restart the worker, republish the same deliveries, drain again and repeat the ID checks. The expected final view contains 9,900 accepted IDs and 100 quarantined IDs. Kafka received 22,000 deliveries over the two passes.

The script leaves the stack running. For a manual run, skip the smoke script and use a fresh run name each time unless you mean to replay.

```bash
docker compose up -d --build
docker compose exec -T worker /stream publish -run demo01 -n 10000
docker compose exec -T worker /stream verify -run demo01 -n 10000 -timeout 90s
```

To inspect consumer offsets, run the following command.

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --group relay-v1 --describe
```

## Interpreting the signals

| View | What to look for |
| --- | --- |
| [Grafana](http://127.0.0.1:3000/d/relay-stream) | Worker and sink reachability, retries, commits, delivery rate, batch p95, time since commit and quarantine share |
| [Prometheus alerts](http://127.0.0.1:9090/alerts) | An unreachable worker or unhealthy sink for 15 seconds, or a quarantine share above 5% for 30 seconds |
| [Metrics](http://127.0.0.1:9091/metrics) | Process counters for committed deliveries. Replays count again and a worker restart resets the counters. |
| [Readiness](http://127.0.0.1:9091/readyz) | A dependency check. Use consumer lag and the ID verifier to establish actual delivery. |

Rate panels need at least two scrapes. Batch p95 and quarantine share can be empty during idle periods. Time since last commit also increases when there is no traffic. The default fixture duplicates every tenth event, including every malformed event, so the quarantine fraction of deliveries is 200 / 11,000 even though only 100 of 10,000 IDs are malformed.

Alerts remain local to Prometheus. To verify the rules without inducing a failure, run `docker compose exec -T prometheus /bin/promtool test rules /etc/prometheus/alerts.test.yml`.

### Recovery and cleanup

- **Worker unavailable** — Inspect `docker compose logs --tail 50 worker`. If the test was interrupted, check `docker compose ps` and use `docker compose unpause worker` for a paused container.
- **Sink unavailable** — Inspect ClickHouse health and the lab password setting. Once the database is healthy, run `docker compose restart worker` if automatic retries were exhausted, then verify the original run.
- **Growing lag** — Compare each partition's committed and end offsets. Confirm that each gap narrows before declaring recovery. Kafka retention is set to 24 hours, with segment-based deletion. Long outages can exceed that window.
- **High quarantine rate** — Compare the new payload schema with the decoder. Inspect the quarantine table before planning any replay.

Use `docker compose down` to stop the lab while keeping Kafka and ClickHouse data. Only use `docker compose down -v` to deliberately discard lab volumes.

### Local trust boundary

The broker and database have no published ports. The worker, Prometheus and Grafana listen on host loopback. The lab uses plaintext service connections, anonymous read-only Grafana access and a public development database password. Set `RELAY_DB_PASSWORD` before first startup to customize it. Use synthetic events only. Keep this stack isolated from shared or public networks.

## Optional Terraform deployment

Compose provisions its own dashboard from [relay.json](grafana/dashboards/relay.json). The [Terraform configuration](terraform/main.tf) can install the same dashboard in a separate Grafana 12 instance with an existing Prometheus data source. Terraform owns a dedicated folder and dashboard there. The data source must scrape Relay with the job label `relay`.

These checks use a mocked Grafana provider and need no credentials. Terraform 1.7+ downloads the pinned provider during initialization.

```bash
terraform -chdir=deploy/terraform init -backend=false
terraform -chdir=deploy/terraform fmt -check -recursive
terraform -chdir=deploy/terraform validate
terraform -chdir=deploy/terraform test
```

To manage a separate instance, supply `GRAFANA_URL` and a scoped `GRAFANA_AUTH` service account token through your secret manager. Set `TF_VAR_prometheus_uid` to the target data source UID. Review the plan before applying it. The configuration defaults to `relay-prom` and does not overwrite an existing dashboard. Use a separate state per instance and keep state out of source control.

```bash
terraform -chdir=deploy/terraform plan
terraform -chdir=deploy/terraform apply
```
