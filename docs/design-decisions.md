# Design Decisions

## ADR-001: SQLite is the source of truth

**Decision:** Persist lifecycle state before adding a job to the local queue.

**Why:** A process can reconstruct the queue after restart. Persisting heap internals would couple durability to one Python data structure.

**Consequence:** SQLite write latency limits throughput, but correctness is explicit and measurable.

## ADR-002: Two heaps instead of one

**Decision:** Use a run-time heap for future jobs and a priority heap for ready jobs.

**Why:** A single tuple `(run_at, -priority)` lets microsecond submission differences defeat priority. Time should only determine eligibility.

**Consequence:** Common `put` and `get` remain logarithmic. Cancellation scans both heaps and is `O(n)`; cancellation is assumed less frequent than dequeue.

## ADR-003: Fixed thread pool

**Decision:** Use a fixed number of worker threads.

**Why:** It demonstrates producer/consumer coordination and works well for I/O-bound handlers without third-party dependencies.

**Consequence:** CPU-heavy jobs need process or container executors. Threads require cooperative cancellation.

## ADR-004: Conditional database claim

**Decision:** Treat local queue entries as hints and use a state-guarded database update as the ownership boundary.

**Why:** Multiple local entries or worker processes can race. Exactly one update from `PENDING/RETRYING` to `RUNNING` succeeds.

**Consequence:** The database, not the heap, determines correctness.

## ADR-005: Leased ownership

**Decision:** A `RUNNING` job has a worker owner and expiry timestamp refreshed by heartbeats.

**Why:** Permanent ownership would leave jobs stuck after worker death.

**Consequence:** Lease duration must exceed expected heartbeat delays. Long garbage-collection pauses may cause recovery and duplicate attempts, so handlers still require idempotency.

## ADR-006: Explicit `FAILED` state

**Decision:** Record failure before applying retry policy.

**Why:** Execution outcome and policy outcome are separate concepts.

**Consequence:** `FAILED` is usually short-lived but remains useful for auditing and metrics.

## ADR-007: Full jitter

**Decision:** Sample retry delay uniformly from zero to the exponential cap.

**Why:** Deterministic retry times create a thundering herd after shared outages.

**Consequence:** Exact retry time is nondeterministic; tests inject a seeded random source or disable jitter.

## ADR-008: Durable polling for external producers

**Decision:** The scheduler thread periodically scans SQLite for dispatchable jobs not present in its local admitted set.

**Why:** A worker process and a CLI/API producer do not share memory. A pure local queue would never see externally inserted jobs.

**Consequence:** Polling adds database reads and a bounded discovery delay. PostgreSQL notifications or a broker are the scaling path.

## ADR-009: Process-local backpressure

**Decision:** Bound one engine’s admitted jobs using a semaphore and bounded queue.

**Why:** It prevents local memory growth and gives callers a clear overload signal.

**Consequence:** Independent producers can create a durable database backlog beyond one engine’s capacity. Global quotas require Redis or PostgreSQL.

## ADR-010: Honest idempotency boundary

**Decision:** Provide stable effect keys and a local ledger, but require downstream systems to honor the same key.

**Why:** No local transaction can atomically commit with an arbitrary remote payment provider.

**Consequence:** The system offers at-least-once delivery with idempotent receivers, not magical exactly-once execution.
