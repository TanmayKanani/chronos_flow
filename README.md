# ChronosFlow

**A durable Python job scheduler with a fixed-size worker pool, delayed and cron jobs, priority ordering, retries with exponential backoff and jitter, dead-letter handling, idempotent side effects, lease recovery, backpressure, and graceful shutdown.**

[![CI](https://github.com/TanmayKanani/chronos_flow/actions/workflows/ci.yml/badge.svg)](https://github.com/TanmayKanani/chronos_flow/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.10%2B-blue)](https://www.python.org/)
[![License](https://img.shields.io/badge/license-MIT-green)](LICENSE)

ChronosFlow is built from first principles to demonstrate internal scheduling mechanisms: explicit state machine lifecycle transitions, dual-heap delay/priority queues, durable persistence, worker lease heartbeats, exponential backoff with full jitter, idempotency ledgers, and graceful shutdown semantics.

> **Scope**: ChronosFlow is a production-grade single-host scheduler and worker-pool implementation. SQLite WAL mode serves as the durable source of truth.

## Technical Architecture Highlights

| System Component | Implementation Details |
|---|---|
| LLD and state machines | Explicit guarded job transitions |
| Concurrency | Fixed worker pool, atomic claims, thread-safe dual-heap queue |
| Failure handling | Capped exponential backoff, full jitter, DLQ, manual requeue |
| Time-based work | Delayed jobs and dependency-free five-field cron parsing |
| Correctness | Idempotency keys and an effect ledger with leases |
| Production behavior | Heartbeats, expired-worker recovery, backpressure, graceful shutdown |
| Operability | CLI, optional FastAPI control plane, tests, benchmarks, CI |

## Lifecycle

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> RUNNING: worker atomically claims
    PENDING --> CANCELLED: cancel before execution
    RUNNING --> SUCCEEDED: handler returns
    RUNNING --> FAILED: handler raises / lease expires
    FAILED --> RETRYING: attempts remain
    FAILED --> DEAD: retry budget exhausted
    RETRYING --> RUNNING: retry becomes due
    RETRYING --> CANCELLED: cancel before retry
    SUCCEEDED --> [*]
    DEAD --> [*]
    CANCELLED --> [*]
```

`FAILED` is deliberately observable but transient. Retry policy moves it to `RETRYING` or `DEAD` immediately after recording the failure.

## Architecture

```mermaid
flowchart LR
    P[Producers: Python / CLI / HTTP] --> A[Admission controller]
    A --> S[(SQLite durable store)]
    A --> Q[Bounded delay-priority queue]
    C[Scheduler loop: cron + durable poll + lease recovery] --> S
    C --> Q
    Q --> W1[Worker 1]
    Q --> W2[Worker 2]
    Q --> WN[Worker N]
    W1 --> R[Task registry]
    W2 --> R
    WN --> R
    W1 --> S
    W2 --> S
    WN --> S
    W1 --> E[Idempotent effect ledger]
    W2 --> E
    WN --> E
    S --> D[Dead-letter queue]
```

The queue uses two heaps:

1. A **future heap** ordered by `run_at`.
2. A **ready heap** ordered by descending priority and FIFO sequence.

Time determines eligibility; priority chooses among eligible jobs. `put` and `get` are `O(log n)` in the common path. The scheduler loop also polls SQLite, so an already-running worker pool discovers jobs submitted by a separate CLI or API process.

## Installation

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
python -m pip install -e ".[dev,api]"
```

Core scheduling has no third-party runtime dependency. FastAPI is optional.

## Quick start

```python
from chronosflow import RetryPolicy, SchedulerEngine, SQLiteJobStore, TaskRegistry

registry = TaskRegistry()

@registry.register("reports.generate")
def generate_report(context, payload):
    context.raise_if_cancelled()
    return {"report_id": f"report-{payload['account_id']}"}

engine = SchedulerEngine(
    store=SQLiteJobStore("chronosflow.db"),
    registry=registry,
    workers=4,
    max_pending_jobs=1_000,
)
engine.start()

job = engine.submit(
    "reports.generate",
    {"account_id": 42},
    priority=20,
    retry_policy=RetryPolicy(
        max_attempts=5,
        base_delay_seconds=1,
        max_delay_seconds=60,
        jitter=True,
    ),
    idempotency_key="report-request-42",
)

finished = engine.wait_for(job.id, timeout=10)
print(finished.state, finished.result)

report = engine.shutdown(timeout=15, drain=True)
print(report)
```

## Delayed jobs

```python
engine.submit(
    "emails.send",
    {"user_id": 10},
    delay_seconds=300,
    priority=5,
)
```

A delayed job is written to SQLite before it enters the local queue. If the process stops, a later engine start rehydrates it.

## Recurring cron jobs

```python
engine.schedule_cron(
    "reports.daily",
    "0 2 * * *",  # every day at 02:00 UTC
    {"region": "in-west"},
    idempotency_prefix="daily-report",
)
```

The parser supports wildcards, lists, ranges, and steps:

```text
*/15 9-17 * * 1-5
0,30 * * * *
0 3 1-7 * 1
```

All cron schedules are evaluated in UTC. When both day-of-month and day-of-week are restricted, traditional cron OR semantics are used.

## Retry policy

```python
RetryPolicy(
    max_attempts=5,
    base_delay_seconds=2,
    max_delay_seconds=120,
    jitter=True,
)
```

Without jitter, the delay after failed attempt `n` is:

```text
min(max_delay, base_delay × 2^(n-1))
```

With full jitter, the scheduler samples uniformly between `0` and that cap. This avoids many failing jobs retrying simultaneously.

## Idempotent payments and external side effects

```python
@registry.register("payments.capture")
def capture_payment(context, payload):
    def call_gateway(stable_key: str):
        # Pass stable_key to Stripe/Razorpay/your gateway as its idempotency key.
        return gateway.capture(
            payment_id=payload["payment_id"],
            idempotency_key=stable_key,
        )

    payment = context.run_once("capture", call_gateway)

    # A crash here causes a retry. The completed effect is returned instead of
    # blindly calling the gateway again.
    update_order(payload["order_id"], payment)
    return payment
```

ChronosFlow stores effect status and result under:

```text
<job idempotency key or job id>:<effect name>
```

**Important correctness boundary:** no local library can guarantee exactly-once execution across an arbitrary external system and a process crash. The stable key must also be honored by the downstream payment provider. ChronosFlow prevents normal retry duplication and makes the remaining crash window explicit.

## Backpressure

`max_pending_jobs` is a local admission limit for jobs currently owned by one engine. In the normal single-control-plane deployment, it covers active jobs (`PENDING`, `RUNNING`, `FAILED`, and `RETRYING`). Producers can either fail immediately or wait for capacity:

```python
from chronosflow.exceptions import BackpressureError

try:
    engine.submit("images.resize", payload, timeout=0.25)
except BackpressureError:
    # Return HTTP 429, slow the producer, or route elsewhere.
    ...
```

This prevents unbounded memory growth when producers are faster than consumers.

## Graceful shutdown

```python
report = engine.shutdown(timeout=20, drain=True)
```

Shutdown follows four steps:

1. Stop accepting new jobs and schedules.
2. Stop workers from claiming additional jobs.
3. Preserve queued and delayed jobs in SQLite for the next start.
4. Wait for in-flight handlers. At timeout, set a cooperative cancellation flag.

Long-running tasks should call `context.raise_if_cancelled()` or inspect `context.cancel_requested`. Python threads cannot be killed safely; the package is honest about that limitation instead of pretending a force kill is safe.

## Worker crash recovery

Workers claim a job with a time-limited lease and refresh it using heartbeats. On startup, expired `RUNNING` jobs are atomically recovered:

- `RETRYING` when attempts remain.
- `DEAD` when the retry budget is exhausted.

This addresses the classic failure: “the worker died after taking the message, so the job is stuck forever.”

## CLI

The CLI includes safe built-in tasks: `system.echo`, `system.sleep`, and `system.fail`.

```bash
# Terminal 1: run workers
chronosflow --database jobs.db worker --workers 4

# Terminal 2: submit work
chronosflow --database jobs.db submit system.echo \
  --payload '{"message":"hello"}' \
  --priority 10 \
  --idempotency-key request-1001

chronosflow --database jobs.db list --state SUCCEEDED
chronosflow --database jobs.db dlq
chronosflow --database jobs.db requeue JOB_ID
chronosflow --database jobs.db schedule system.echo "*/5 * * * *" \
  --payload '{"source":"cron"}'
```

Application-specific tasks must be registered in the worker process. The built-in CLI tasks are intentionally limited.

## Optional FastAPI control plane

```bash
chronosflow --database jobs.db serve --workers 4 --port 8000
```

Open:

```text
http://127.0.0.1:8000/docs
```

Endpoints include:

- `POST /jobs`
- `GET /jobs`
- `GET /jobs/{id}`
- `POST /jobs/{id}/cancel`
- `POST /schedules`
- `GET /schedules`
- `GET /dead-letters`
- `POST /dead-letters/{id}/requeue`

## Validation

The supplied test suite covers:

- Lifecycle transition guards
- Retry/backoff math
- Priority and delayed queue behavior
- Concurrent worker execution
- Submission idempotency
- Side-effect idempotency across retries
- Backpressure
- Cancellation
- Graceful and non-draining shutdown
- Expired lease recovery
- Recurring schedule materialization
- Dead-letter requeue
Current local validation report is available in [docs/validation-report.md](docs/validation-report.md).

## Benchmarks

Measured in this build environment using Python 3.13 and SQLite on local ephemeral storage:

| Benchmark | Result |
|---|---:|
| Ready-queue puts | 324,321 ops/s |
| Ready-queue gets | 296,681 ops/s |
| 1,000 no-op jobs, 8 workers | 233 jobs/s end-to-end |
| Submission throughput | 257 jobs/s |
| Job latency p50 | 663 ms |
| Job latency p99 | 1,192 ms |

These are development-machine measurements, not universal promises. SQLite commit latency dominates the end-to-end job result. Reproduce them with:

```bash
PYTHONPATH=src python benchmarks/priority_queue.py --operations 50000
PYTHONPATH=src python benchmarks/throughput.py --jobs 1000 --workers 8
```

See [docs/benchmarks.md](docs/benchmarks.md) for interpretation and benchmarking rules.

## Project layout

```text
chronosflow/
├── src/chronosflow/
│   ├── engine.py          # lifecycle orchestration and worker pool
│   ├── queueing.py        # bounded delayed priority queue
│   ├── store.py           # durable SQLite state and atomic claims
│   ├── state_machine.py   # legal lifecycle transitions
│   ├── cron.py            # dependency-free cron parser
│   ├── registry.py        # command/task registry
│   ├── models.py          # domain objects and retry policy
│   ├── api.py             # optional FastAPI control plane
│   └── cli.py             # operational CLI
├── tests/
├── examples/
├── benchmarks/
├── docs/
└── .github/workflows/
```

## Design patterns demonstrated

| Pattern | Usage |
|---|---|
| State machine | Job lifecycle and transition validation |
| Command | Registered task handlers represent executable commands |
| Repository | `SQLiteJobStore` isolates persistence |
| Strategy | `RetryPolicy` controls backoff behavior |
| Producer/consumer | Producers submit to a bounded queue; workers consume |
| Registry | Task names are resolved to handlers at runtime |
| Lease | Workers own jobs temporarily and refresh ownership |
| Idempotent receiver | Stable request/effect keys deduplicate execution |

## Deliberate limitations and scaling path

ChronosFlow is designed to be explainable, not to hide tradeoffs.

| Current choice | Limitation | Production scaling path |
|---|---|---|
| SQLite WAL | Single-machine write bottleneck | PostgreSQL with `FOR UPDATE SKIP LOCKED` |
| Local dual-heap queue | Queue state is process-local | Redis sorted sets, RabbitMQ, or Kafka |
| Thread workers | Best for I/O-bound work | Process workers or containerized executors |
| Local admission semaphore | Capacity is per control-plane process | Global quota in Redis/PostgreSQL |
| Polling cron materializer | Small scheduling delay | Leader-elected scheduler and wake-up notifications |
| Cooperative cancellation | Cannot safely kill Python threads | Subprocess/task isolation with OS termination |

See [docs/scaling.md](docs/scaling.md) for the exact migration plan.

Additional engineering documents:

- [Design decisions](docs/design-decisions.md)
- [Failure matrix](docs/failure-matrix.md)
- [Testing strategy](docs/testing.md)

## Architecture & Design Q&A

Key architectural discussions and design rationale:

1. Why is `FAILED` separate from `RETRYING`?
2. Why does the queue use two heaps?
3. How does atomic claim prevent two workers running one job?
4. What happens if a worker dies after claiming a job?
5. Why does jitter matter?
6. Why is exactly-once delivery not generally possible?
7. What is preserved during graceful shutdown?
8. How would you replace SQLite for 100 worker machines?
9. Where can backpressure still fail across multiple API instances?
10. How would you guarantee per-customer fairness?

Detailed explanations and trade-offs are documented in [docs/interview-guide.md](docs/interview-guide.md).

## Development

```bash
python -m pip install -e ".[dev,api]"
pytest --cov=chronosflow --cov-report=term-missing
ruff check .
```

## Security

Do not submit untrusted Python code as a task. Task names resolve only to handlers registered by the application. See [SECURITY.md](SECURITY.md).

## License

Distributed under the [MIT License](LICENSE).

