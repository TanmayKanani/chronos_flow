# Validation Report

## Environment

- Python: 3.13.5
- Date: 23 July 2026
- Storage: local ephemeral filesystem
- Database: SQLite WAL

## Automated tests

```text
49 passed
```

Covered behaviors include:

- State transitions and terminal-state guards
- Retry delay and full jitter bounds
- Cron parsing and next-occurrence calculation
- Future/ready heap priority behavior
- Durable success and result persistence
- Retry-to-success flow
- Retry exhaustion and DLQ creation
- Submission and side-effect idempotency
- Admission backpressure
- Delayed execution
- Priority selection
- Graceful draining and cooperative cancellation
- Pending-job cancellation
- Worker-lease recovery
- Recurring job materialization
- Manual dead-letter requeue
- Store conflict and effect-lease behavior

## Coverage

```text
90.55% total measured core coverage
```

`api.py`, `cli.py`, and built-in demo tasks are excluded from the core coverage gate. The FastAPI flow was separately smoke-tested.

## FastAPI smoke test

Verified:

- `GET /health` returns `200`
- `POST /jobs` returns `202`
- Submitted job progresses to `SUCCEEDED`
- Result is available through `GET /jobs/{id}`

## Cross-process worker validation

Verified with two independent CLI processes sharing one SQLite database:

1. Started `chronosflow worker`.
2. Submitted `system.echo` from a second process.
3. The running pool discovered the durable row through polling.
4. The job reached `SUCCEEDED` with the expected result.
5. `SIGTERM` produced a graceful shutdown report.

The automated suite also covers runtime recovery of a newly expired lease and processing a durable backlog larger than the local heap capacity.

## Benchmarks

### Durable scheduler

```text
jobs: 1000
workers: 8
submission throughput: 257.2 jobs/s
end-to-end throughput: 232.8 jobs/s
latency mean: 576.09 ms
latency p50: 663.23 ms
latency p95: 1,089.81 ms
latency p99: 1,192.25 ms
```

### Dual-heap ready queue

```text
operations: 50000
put throughput: 324,321.4 ops/s
get throughput: 296,681.1 ops/s
```

## Package validation

Verified the final release artifacts by:

- Building both a wheel and source distribution
- Installing the wheel into an isolated target directory
- Importing only from that installed wheel
- Starting a two-worker scheduler against a fresh SQLite database
- Executing a registered job to `SUCCEEDED`
- Confirming the persisted result
- Completing a graceful draining shutdown


## Limitations of this validation

Ruff, Twine, and multi-version Python CI were not installed in the execution environment. GitHub Actions is configured to run those checks. Docker was not required by the core implementation.
