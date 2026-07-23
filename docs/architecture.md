# Architecture

## Goals

ChronosFlow optimizes for five properties:

1. **Durability:** accepted jobs survive process restarts.
2. **Correct ownership:** only one worker can claim a job at a time.
3. **Bounded resource use:** producers cannot grow memory without limit.
4. **Failure visibility:** attempts, errors, retries, and dead jobs are inspectable.
5. **Explainability:** each component maps to a common LLD or system-design concept.

## Components

### `SchedulerEngine`

The facade coordinating submission, cron materialization, workers, retry decisions, cancellation, recovery, and shutdown.

### `SQLiteJobStore`

The source of truth. It stores jobs, schedules, dead letters, and effect-idempotency records. State changes use conditional updates inside `BEGIN IMMEDIATE` transactions.

### `BoundedDelayPriorityQueue`

A local coordination structure, not the durable source of truth. It uses:

- Future heap: `(run_at, sequence)`
- Ready heap: `(-priority, sequence)`

A job is promoted when its `run_at` becomes due.

### `TaskRegistry`

Maps stable string names to Python callables. Persisting a name rather than a function object allows jobs to survive restarts.

### Worker pool

A fixed number of threads call `get`, atomically claim a job, start a heartbeat, execute the handler, and persist the result or retry transition.

## Submission sequence

```mermaid
sequenceDiagram
    participant P as Producer
    participant E as Engine
    participant A as Admission semaphore
    participant S as SQLite
    participant Q as Delay-priority queue

    P->>E: submit(task, payload, key)
    E->>S: find by idempotency key
    alt duplicate
        S-->>E: existing job
        E-->>P: existing job
    else new
        E->>A: acquire capacity
        A-->>E: admitted
        E->>S: INSERT PENDING
        E->>Q: put(job_id, run_at, priority)
        E-->>P: durable job
    end
```

## Execution sequence

```mermaid
sequenceDiagram
    participant Q as Ready queue
    participant W as Worker
    participant S as SQLite
    participant R as Task registry
    participant H as Handler

    W->>Q: get()
    Q-->>W: job_id
    W->>S: conditional claim PENDING/RETRYING -> RUNNING
    alt another worker already claimed
        S-->>W: no row updated
    else claim succeeded
        S-->>W: running job + lease
        W->>R: resolve task name
        R-->>W: handler
        W->>H: execute(context, payload)
        alt success
            H-->>W: result
            W->>S: RUNNING -> SUCCEEDED
        else exception
            H--xW: exception
            W->>S: RUNNING -> FAILED
            alt attempts remain
                W->>S: FAILED -> RETRYING with new run_at
                W->>Q: enqueue retry
            else exhausted
                W->>S: FAILED -> DEAD + DLQ row
            end
        end
    end
```

## Atomic claim

The correctness boundary is a conditional update similar to:

```sql
UPDATE jobs
SET state = 'RUNNING', worker_id = ?, attempt = attempt + 1
WHERE id = ?
  AND state IN ('PENDING', 'RETRYING')
  AND run_at <= ?;
```

Exactly one contender observes `rowcount == 1`. Other workers discard their duplicate local queue entry.

## Why SQLite plus a local queue?

SQLite provides durability and atomic transitions. The heap provides efficient waiting and priority ordering. Rebuilding the heap from SQLite at startup is simpler and safer than attempting to persist Python heap internals.

## Crash scenarios

| Failure | Result |
|---|---|
| Process dies after durable insert but before local enqueue | Startup or durable polling rehydrates the job |
| Two workers dequeue the same job | Conditional claim allows one |
| Worker dies while running | Lease expires; startup recovers it |
| Handler raises | Failure is recorded, then retried or dead-lettered |
| Process dies after external side effect | Stable downstream idempotency key is required |
| Shutdown with delayed jobs | Local heap is discarded; rows remain pending |
