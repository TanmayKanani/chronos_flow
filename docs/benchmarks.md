# Benchmarks

## Rules

A benchmark should report:

- Python version
- OS and CPU
- Storage type
- Worker count
- Job payload
- Durability settings
- Number of operations
- Warm-up method

Do not compare an in-memory queue against a durable scheduler without stating that persistence changes the workload.

## Included benchmarks

### Priority queue

Measures ready-job `put` and `get` operations. This isolates the dual-heap coordination structure.

```bash
PYTHONPATH=src python benchmarks/priority_queue.py --operations 50000
```

### Durable end-to-end scheduler

Submits no-op jobs to SQLite and waits until every job is `SUCCEEDED`.

```bash
PYTHONPATH=src python benchmarks/throughput.py --jobs 1000 --workers 8
```

## Build-environment result

| Metric | Result |
|---|---:|
| Queue put | 324,321 ops/s |
| Queue get | 296,681 ops/s |
| Durable no-op throughput | 233 jobs/s |
| Submission throughput | 257 jobs/s |
| Latency p50 | 663 ms |
| Latency p95 | 1,090 ms |
| Latency p99 | 1,192 ms |

The persistent benchmark is SQLite-write bound. It demonstrates honest durable behavior rather than the much larger number produced by incrementing an in-memory counter.
