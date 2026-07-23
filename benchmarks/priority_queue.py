from __future__ import annotations

import argparse
import time
from datetime import datetime, timedelta, timezone

from chronosflow.queueing import BoundedDelayPriorityQueue


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--operations", type=int, default=100_000)
    args = parser.parse_args()
    queue = BoundedDelayPriorityQueue(args.operations)
    due = datetime.now(timezone.utc) - timedelta(seconds=1)

    started = time.perf_counter()
    for index in range(args.operations):
        queue.put(str(index), run_at=due, priority=index % 101)
    put_elapsed = time.perf_counter() - started

    started = time.perf_counter()
    for _ in range(args.operations):
        queue.get(timeout=1)
    get_elapsed = time.perf_counter() - started

    print(f"operations: {args.operations}")
    print(f"put throughput: {args.operations / put_elapsed:,.1f} ops/s")
    print(f"get throughput: {args.operations / get_elapsed:,.1f} ops/s")


if __name__ == "__main__":
    main()
