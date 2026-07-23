from __future__ import annotations

import argparse
import statistics
import tempfile
import time
from pathlib import Path

from chronosflow import SchedulerEngine, SQLiteJobStore, TaskRegistry
from chronosflow.enums import JobState


def percentile(values: list[float], percentile_value: float) -> float:
    ordered = sorted(values)
    index = min(len(ordered) - 1, int((len(ordered) - 1) * percentile_value))
    return ordered[index]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--jobs", type=int, default=2_000)
    parser.add_argument("--workers", type=int, default=8)
    args = parser.parse_args()

    database = Path(tempfile.mkdtemp()) / "benchmark.db"
    store = SQLiteJobStore(database)
    registry = TaskRegistry()

    @registry.register("noop")
    def noop(context, payload):
        return payload.get("value")

    engine = SchedulerEngine(
        store=store,
        registry=registry,
        workers=args.workers,
        max_pending_jobs=args.jobs + args.workers,
        lease_seconds=10,
        heartbeat_interval_seconds=1,
    )
    engine.start()

    overall_start = time.perf_counter()
    submit_start = time.perf_counter()
    jobs = [engine.submit("noop", {"value": index}) for index in range(args.jobs)]
    submit_elapsed = time.perf_counter() - submit_start

    deadline = time.monotonic() + 120
    while store.state_count(JobState.SUCCEEDED) < args.jobs:
        if time.monotonic() >= deadline:
            raise TimeoutError("benchmark did not finish")
        time.sleep(0.01)
    overall_elapsed = time.perf_counter() - overall_start
    engine.shutdown()

    completed = [store.get_job(job.id) for job in jobs]
    latencies_ms = [
        (job.updated_at - job.created_at).total_seconds() * 1_000 for job in completed
    ]
    print(f"jobs: {args.jobs}")
    print(f"workers: {args.workers}")
    print(f"submission throughput: {args.jobs / submit_elapsed:,.1f} jobs/s")
    print(f"end-to-end throughput: {args.jobs / overall_elapsed:,.1f} jobs/s")
    print(f"latency mean: {statistics.mean(latencies_ms):,.2f} ms")
    print(f"latency p50: {percentile(latencies_ms, 0.50):,.2f} ms")
    print(f"latency p95: {percentile(latencies_ms, 0.95):,.2f} ms")
    print(f"latency p99: {percentile(latencies_ms, 0.99):,.2f} ms")


if __name__ == "__main__":
    main()
