# Relay stream worker

This is the live Kafka and ClickHouse path. Run it in an isolated, disposable environment with synthetic data. The static demo does not connect to this service.

## Run a fixture

From the repository root, start the [Compose stack](../../compose.yaml). Kafka, ClickHouse and their credentials stay inside the Compose network.

```bash
docker compose up --build -d --wait
run="trial-$(date +%s)"
docker compose exec -T worker /stream health
docker compose exec -T worker /stream publish -run "$run" -n 10000
docker compose exec -T worker /stream verify -run "$run" -n 10000 -timeout 90s
curl -fsS http://127.0.0.1:9091/metrics
```

Expected verification output, with your own run name:

```json
{"run":"trial-1","expected":10000,"accepted":9900,"quarantined":100,"missing":0,"unexpected":0,"ok":true}
```

Run IDs accept 1–48 letters, digits, underscores or hyphens. The supported range is 1 to 1,000,000 logical events per fixture. Use a fresh ID for a new experiment. Reuse an ID with the same count to test redelivery.

## What the counts mean

The publisher numbers the fixture from 1 through N, emits each tenth event twice and assigns an unsupported schema version to every hundredth event. The transport key carries the event ID, and a separate Kafka header identifies the run even if the body is unreadable.

| Destination | Kafka deliveries | Unique logical rows |
| --- | ---: | ---: |
| Accepted | 10,800 | 9,900 |
| Quarantine | 200 | 100 |
| Total | 11,000 | 10,000 |

The worker checks the key against the payload, validates the [event contract](../../internal/event/event.go) and retains rejected payloads in base64 with reason, partition and offset. Base64 is reversible. Keep sensitive data out of this lab.

The verifier reconstructs every expected ID and destination from the run and count. It queries both tables using `FINAL` and removes matches from its expected set. A missing ID paired with an extra one fails even if total counts match. It checks identity and routing, not byte-for-byte payload equality.

For a replay, the previous run's rows might already satisfy the check. Wait for consumer lag to reach zero on every partition before declaring the replay successful. The [stack smoke test](../../scripts/stack-smoke.sh) checks this condition.

## Recovery contract

1. A worker polls up to 2,000 records and blocks partition rebalances during the batch. Kafka auto-commit is disabled.
2. The worker writes accepted rows, then quarantined rows, using synchronous HTTP requests. Each insert waits for the ClickHouse response to finish.
3. The worker commits Kafka offsets only after both writes succeed. On a write error it retries the whole batch, waiting 250 ms, 500 ms, 1 second and 2 seconds. A batch has a 55-second deadline.
4. If writes or the offset commit fail, the worker exits without polling later offsets. Restore the dependency and restart the same group with `docker compose restart worker` if necessary.

This provides at-least-once delivery within Kafka retention. A partial write or failed offset commit may cause another physical insert. The accepted table replaces rows by `(run, id)`. Quarantine also includes the original encoded bytes in the key. Both tables use `ReplacingMergeTree(kafka_offset)`. Queries with `FINAL` collapse replays before background merges finish. Ordinary row counts can temporarily include repeats.

The fixture assumes immutable events and consistent partition routing for a key. Offsets from different partitions cannot order conflicting versions of an event. There is no atomic transaction across the two tables and Kafka. This single-broker lab cannot withstand loss of its broker volume.

## Operations

| Path | What it tells you |
| --- | --- |
| `/healthz` | The HTTP process can respond. |
| `/readyz` | ClickHouse answered a query and the Kafka client reached a broker. This does not prove the consumer is caught up. |
| `/metrics` | Prometheus counters for committed deliveries, successful batches, retries, a batch duration histogram, latest commit time and last observed ClickHouse availability. Counters reset on worker restart. |

For a native setup, create the topic on your local Kafka broker, grant the ClickHouse user access to create, write and read both lab tables in the default database, then build with `go build -o /tmp/stream ./cmd/stream`. Run `/tmp/stream worker` and use the same publish and verify arguments in another terminal.

| Variable | Native default |
| --- | --- |
| `KAFKA_BROKERS` | `localhost:9092` (comma-separated) |
| `KAFKA_TOPIC` | `relay-audit` |
| `KAFKA_GROUP` | `relay-v1` |
| `CLICKHOUSE_URL` | `http://localhost:8123` |
| `CLICKHOUSE_USER` | `default` |
| `CLICKHOUSE_PASSWORD` | Empty |
| `METRICS_ADDR` | `:9091` (set to `127.0.0.1:9091` outside containers) |
