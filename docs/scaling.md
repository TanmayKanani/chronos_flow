# Scaling Path

## Stage 1: current design

- One host
- SQLite WAL
- Thread worker pool
- Local delay/priority queue
- Durable restart recovery

Good for learning, internal tools, and moderate I/O workloads.

## Stage 2: PostgreSQL

Replace SQLite with PostgreSQL and claim jobs using:

```sql
SELECT id
FROM jobs
WHERE state IN ('PENDING', 'RETRYING')
  AND run_at <= now()
ORDER BY priority DESC, run_at ASC
FOR UPDATE SKIP LOCKED
LIMIT 1;
```

Benefits:

- Multiple worker hosts
- Better concurrent writes
- Strong operational tooling
- Global admission and tenant quotas

## Stage 3: external broker

Use RabbitMQ, Redis Streams, or Kafka for delivery, while PostgreSQL remains the control plane and audit store.

The transactional outbox pattern prevents the database and broker from disagreeing:

1. Job and outbox message commit together.
2. Relay publishes outbox rows.
3. Consumer uses job/effect idempotency keys.

## Stage 4: isolated executors

Run tasks in child processes, containers, or Kubernetes jobs for:

- CPU-heavy work
- Hard timeouts
- Memory limits
- Untrusted or crash-prone code

## Stage 5: scheduler high availability

Use leader election or database advisory locks so exactly one scheduler materializes recurring occurrences at a time.
