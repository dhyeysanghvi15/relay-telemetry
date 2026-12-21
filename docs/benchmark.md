# How quickly do all the IDs arrive?

With one Go worker, the median run took **3.852 seconds** to publish and reconcile 100,000 logical IDs through Kafka and ClickHouse. That works out to **25,959 verified IDs/s** in this local experiment. The faster publisher-only rate measures a different thing.

## Results from a native run

The [benchmark](../scripts/benchmark.py) runs one warmup, then three sequential trials against the same services. Every trial uses a fresh run ID. Every tenth event is duplicated and every hundredth ID declares an unsupported schema version, so duplicates include malformed records.

| Phase | Logical IDs | Kafka deliveries | Publish (s) | Deliveries/s | Start to verified (s) | Verified IDs/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Warmup | 10,000 | 11,000 | 0.442167 | 24,877.5 | 1.005486 | 9,945.4 |
| Trial 1 | 100,000 | 110,000 | 1.465740 | 75,047.4 | 3.602539 | 27,758.2 |
| Trial 2 | 100,000 | 110,000 | 0.795435 | 138,289.1 | 4.124770 | 24,243.8 |
| Trial 3 | 100,000 | 110,000 | 1.093015 | 100,639.1 | 3.852229 | 25,959.0 |
| **Median of trials** | **100,000** | **110,000** | **1.093015** | **100,639.1** | **3.852229** | **25,959.0** |

Each measured run returned **99,000 accepted and 1,000 quarantined IDs**, with zero missing and zero unexpected. Across the three measured runs that is 330,000 deliveries, 297,000 accepted IDs and 3,000 quarantined IDs. The warmup returned 9,900 accepted and 100 quarantined. Independent ClickHouse `FINAL` queries confirmed the row and distinct ID counts for each destination.

The environment was a shared Linux x86-64 host with nine visible CPUs and 9.7 GiB of memory. The Go 1.25.7 CLI, one worker, one Apache Kafka 4.1.2 KRaft broker on Java 21 and ClickHouse 25.3.6.56 ran on loopback. Kafka used three partitions, replication factor one and a 512 MiB JVM heap. Python 3.12 timed the commands. No Docker startup or monitoring stack was included.

## Repeat with Compose

Use Python 3.9+ and Docker Compose v2. Run from the repository root against a dedicated local stack. If your worker is already running and healthy, skip the first line.

```sh
docker compose up -d --build --wait worker
python3 scripts/benchmark.py
```

For a quicker check, use `python3 scripts/benchmark.py -n 5000`. The warmup uses the smaller of 10,000 and the requested size. Every invocation publishes new synthetic data. The script prints one JSON object per run and a final median, exiting with an error if any run fails to reconcile. In Compose mode it invokes `docker compose exec -T worker /stream` for each command, so your measurements include Docker's command overhead.

## Repeat with native binaries

Start a disposable Kafka broker and ClickHouse server as above. Use a fresh database, an empty `relay-audit` topic with three partitions and a single worker. The CLI creates the two ClickHouse tables. With the local broker on port 9092 and ClickHouse HTTP on port 8123, run the following in a dedicated terminal.

```sh
go build -trimpath -o ./stream ./cmd/stream
KAFKA_BROKERS=127.0.0.1:9092 CLICKHOUSE_URL=http://127.0.0.1:8123 METRICS_ADDR=127.0.0.1:9091 ./stream worker
```

In a second terminal at the repository root, run the benchmark after `./stream health` succeeds. Supply the same `CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD` to both terminals if your test server requires credentials.

```sh
KAFKA_BROKERS=127.0.0.1:9092 CLICKHOUSE_URL=http://127.0.0.1:8123 METRICS_ADDR=127.0.0.1:9091 python3 scripts/benchmark.py --native ./stream
```

## Read the two rates correctly

- **Deliveries/s** divides acknowledged Kafka messages, including duplicates, by the time from just before starting the publisher until the publisher exits and its JSON is parsed.
- **Verified IDs/s** divides logical IDs by the time from that same start until the verifier exits and its JSON is parsed. The verifier queries ClickHouse with `FINAL` and compares each ID and its expected destination to the fixture manifest.

Both intervals use Python's monotonic `time.perf_counter()`. The longer interval includes CLI startup, fixture generation, network round trips, reading and checking the results, and a 500 ms wait between unsuccessful verification polls. Trial 2 had the fastest publisher but the slowest reconciliation. A Kafka acknowledgement alone cannot tell an analyst when a record becomes queryable.

This small experiment measures batch completion on a shared host. It does not measure per-event tail latency, sustained capacity, replicated durability or time to commit the last consumer offset. For replay and storage failure behavior, see the [failure drills](failure-drills.md).
