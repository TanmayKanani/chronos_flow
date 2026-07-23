# Resume and Interview Guide

## Project title

**ChronosFlow — Durable Job Scheduler and Worker Pool**

## Resume bullets

Use only metrics you personally reproduced after cloning and running the project.

```text
• Built a durable Python job scheduler with a fixed-size worker pool, delayed and
  cron execution, priority ordering, and explicit PENDING → RUNNING →
  SUCCEEDED/FAILED → RETRYING/DEAD lifecycle transitions.

• Implemented failure recovery using worker leases and heartbeats, capped
  exponential backoff with full jitter, a dead-letter queue, and manual requeue;
  achieved ~90% measured core test coverage across 49 automated tests.

• Prevented duplicate submissions and retry-driven payment duplication using
  unique job idempotency keys and a leased side-effect ledger; added bounded
  admission control and graceful shutdown that preserves queued work durably.
```

After running your own benchmarks, a stronger third bullet may be:

```text
• Benchmarked [X] durable jobs/s with [N] workers and [Y] queue ops/s, documenting
  p50/p95/p99 latency and the SQLite-to-PostgreSQL scaling path.
```

## 60-second explanation

> ChronosFlow is a durable worker-pool scheduler I built to understand the internals behind systems such as Celery. Producers submit named tasks, and jobs are persisted in SQLite before entering a bounded delay-priority queue. A fixed worker pool atomically claims due jobs, maintains leases through heartbeats, and moves each job through an explicit state machine. Failures use exponential backoff with full jitter, then go to a dead-letter queue when attempts are exhausted. I also implemented idempotency at submission and side-effect level, backpressure, cron materialization, recovery of jobs owned by dead workers, and graceful shutdown that drains in-flight work while preserving queued jobs for restart.

## Deep interview questions

### Why use a state machine instead of setting strings anywhere?

It centralizes legal transitions and makes invalid states impossible through normal APIs. A terminal `SUCCEEDED` job cannot accidentally return to `RUNNING`. It also makes tests and metrics clearer.

### Why are `FAILED` and `RETRYING` separate?

`FAILED` describes an execution outcome; `RETRYING` describes a policy decision. Separating them lets the system record the failure before deciding whether the retry budget allows another attempt.

### Why two heaps?

Future jobs need earliest-time ordering, while ready jobs need highest-priority ordering. A single `(run_at, -priority)` heap causes tiny submission-time differences to override priority. Two heaps let time gate eligibility and priority select among eligible jobs.

### How do you stop duplicate execution?

Local queue entries are hints. SQLite owns truth. A worker uses a conditional state update from `PENDING`/`RETRYING` to `RUNNING`. Only one contender updates one row; all others receive no claim.

### What if a worker dies after claiming a job?

The claim includes a lease. A heartbeat extends it. On restart, expired leases are recovered to `RETRYING`, or `DEAD` if no attempt remains.

### Why jitter?

Deterministic backoff can synchronize thousands of retries after an outage. Full jitter spreads requests over the retry interval and reduces a thundering herd.

### Does `run_once` guarantee exactly once?

Not by itself across an external side effect. There is a crash window after an external provider succeeds but before local completion is persisted. The stable effect key must be passed to a downstream provider that supports idempotency. The real guarantee is at-least-once job delivery plus an idempotent receiver.

### How does graceful shutdown work?

The engine rejects new work, stops scheduling and dequeuing, discards only the local heap, keeps pending rows in SQLite, waits for in-flight handlers, and finally signals cooperative cancellation if the timeout expires.

### Why not kill the worker thread?

Python cannot safely kill an arbitrary thread. It could hold a lock or be midway through a transaction. Hard cancellation requires process or container isolation.

### What is the backpressure boundary?

The semaphore is process-local. It is correct for a single control plane. Multiple API replicas need a global limit stored atomically in Redis or PostgreSQL.

### How would you scale to many machines?

Move claims to PostgreSQL using `FOR UPDATE SKIP LOCKED`, use a transactional outbox to publish to a broker, use containerized workers, and add scheduler leader election. Preserve the same state machine and idempotency keys.

## Demo plan

Record a three-minute video:

1. Show the architecture diagram.
2. Start four workers.
3. Submit high- and low-priority jobs.
4. Run a flaky task and show retries.
5. Exhaust a task into the DLQ and requeue it.
6. Run the payment example and show two handler attempts but one side effect.
7. Start a long task, shut down, and show graceful draining.
8. Show test coverage and benchmark output.

## What not to claim

Do not say:

- “Exactly-once execution” without explaining downstream idempotency.
- “Distributed queue” when using the default local heap and SQLite.
- “Production replacement for Celery/Airflow.”
- Benchmark numbers from a machine you did not run.

Say:

- “Durable single-host scheduler with a clear PostgreSQL/broker scaling path.”
- “At-least-once execution with idempotent side-effect support.”
- “Atomic claim and lease-based crash recovery.”
