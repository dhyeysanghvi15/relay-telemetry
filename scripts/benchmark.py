#!/usr/bin/env python3
"""Time acknowledged Kafka delivery and complete ClickHouse reconciliation."""

import argparse
import json
import statistics
import subprocess
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def invoke(prefix, *args):
    cmd = [*prefix, *args]
    result = subprocess.run(cmd, cwd=ROOT, stdout=subprocess.PIPE, text=True, timeout=105)
    if result.returncode:
        raise SystemExit(f"{args[0]} failed (exit {result.returncode}): {result.stdout.strip()}")
    return result.stdout


def trial(prefix, count, phase):
    run = "bench_" + uuid.uuid4().hex
    args = ["-run", run, "-n", str(count)]
    start = time.perf_counter()
    published = json.loads(invoke(prefix, "publish", *args))
    ack = time.perf_counter()
    report = json.loads(invoke(prefix, "verify", *args))
    end = time.perf_counter()

    deliveries, rejected = count + count // 10, count // 100
    expected = dict(run=run, expected=count, accepted=count - rejected,
                    quarantined=rejected, missing=0, unexpected=0, ok=True)
    if (published["run"] != run or published["logical"] != count
            or published["published"] != deliveries or report != expected):
        raise SystemExit(f"Fixture mismatch: {published!r} {report!r}")

    return dict(phase=phase, **report, published=deliveries,
                publish_s=round(ack - start, 6), verified_s=round(end - start, 6),
                deliveries_per_s=round(deliveries / (ack - start), 1),
                verified_ids_per_s=round(count / (end - start), 1))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--native", metavar="BINARY", type=Path,
                        help="use a local stream executable and running worker instead of Compose")
    parser.add_argument("-n", type=int, default=100_000, help="logical IDs per measured run")
    args = parser.parse_args()
    if not 1 <= args.n <= 1_000_000:
        parser.error("-n must be between 1 and 1,000,000")
    prefix = ([str(args.native.resolve())] if args.native else
              ["docker", "compose", "exec", "-T", "worker", "/stream"])
    invoke(prefix, "health")
    print(json.dumps(trial(prefix, min(10_000, args.n), "warmup")), flush=True)
    samples = []
    for i in range(1, 4):
        row = trial(prefix, args.n, f"trial_{i}")
        print(json.dumps(row), flush=True)
        samples.append(row)
    rates = ("publish_s", "verified_s", "deliveries_per_s", "verified_ids_per_s")
    median = {key: statistics.median(s[key] for s in samples) for key in rates}
    print(json.dumps(dict(phase="median", trials=len(samples), **median)))


if __name__ == "__main__":
    try:
        main()
    except (OSError, subprocess.TimeoutExpired, json.JSONDecodeError, KeyError) as exc:
        sys.exit(f"Benchmark failed: {exc}")
