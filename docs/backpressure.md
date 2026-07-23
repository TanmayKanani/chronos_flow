# Backpressure

## Problem

Without backpressure, an API may accept millions of jobs while four workers process only hundreds per second. Memory, database size, and latency grow until the system fails.

## Admission control

ChronosFlow uses a bounded semaphore for locally admitted active jobs and a bounded local queue. A submission can:

- Fail immediately with `BackpressureError`
- Wait up to a caller-provided timeout

The slot stays occupied across retries and is released only at a terminal state or cancellation.

## HTTP mapping

An API should normally map `BackpressureError` to HTTP `429 Too Many Requests` and may include `Retry-After`.

## Multi-process caveat

The semaphore is process-local. Separate producers can write durable jobs to SQLite and the worker poller will discover them, but their combined backlog can exceed a single engine’s local capacity. A multi-instance deployment needs a global counter or quota enforced atomically in Redis/PostgreSQL.

## Fairness extension

Global FIFO priority can starve low-priority tenants. A production design could use:

- Per-tenant queues
- Weighted fair queuing
- Deficit round robin
- Per-tenant concurrency limits
