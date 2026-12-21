# What happens when storage fails?

Relay writes the accepted rows, writes any quarantine rows, then commits the Kafka offsets. What happens if the first write succeeds but the second fails? These drills test that boundary and a temporary stall.

## Observed results

I ran each drill on its own local Linux installation with the Go worker, Apache Kafka 4.1.2 in KRaft mode (one broker, three partitions, replication factor one) and ClickHouse 25.3.6.56. Each run started with a separate 100-ID warmup. The figures below exclude that warmup.

| Fault | During the fault | After recovery |
| --- | --- | --- |
| ClickHouse process suspended for 8.265 seconds | Published 11,000 deliveries for 10,000 IDs. Readiness returned 503, liveness stayed up, one write retry occurred and the committed batch count did not advance. | Readiness returned 200. Verification found 9,900 accepted IDs, 100 quarantined, zero missing and zero unexpected. |
| Quarantine table temporarily renamed | Published 1,100 deliveries for 1,000 IDs. All 990 valid IDs were visible, but no rejected IDs were stored. The worker retried after 250 ms, 500 ms, 1 s and 2 s, then exited without committing the failed batch. | After restoring the table and restarting the same consumer group, all 1,100 deliveries replayed. Verification found 990 accepted IDs, 10 quarantined, zero missing and zero unexpected. |

In the first run, verification finished about 550 ms after resuming ClickHouse. That interval includes a 500 ms polling loop. This single observation includes scheduling jitter. The number of rows visible before a crash depends on batch boundaries.

## Repeat locally with Docker Compose

The [fault script](../scripts/storage-faults.sh) adapts the native process tests to the [Compose stack](../compose.yaml). Docker pause replaces the process suspension. The temporary override disables automatic worker restarts so you can inspect the partial write before the worker recreates the missing table.

Run this command from the repository root with Docker Compose v2, curl and an available local port 9091. Use only a disposable local Docker engine. The script creates a unique project with fresh volumes and removes **only that project and its volumes** on exit. It does not connect to a pre-existing Kafka or ClickHouse server.

```bash
bash scripts/storage-faults.sh
```

The verifier compares the expected ID and destination for **every** event with the logical rows returned by ClickHouse `FINAL`. Physical duplicate rows may still exist before merges. This demonstrates at-least-once delivery and logical deduplication for immutable fixtures. It does not establish atomicity across tables, protection against broker disk loss or safe handling of conflicting payloads for one ID.
