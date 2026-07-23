# Testing Strategy

## Unit tests

- State transition legality
- Retry formula and jitter bounds
- Cron parsing and matching
- Future and ready heap ordering
- Registry validation
- Job model validation

## Integration tests

- SQLite result persistence
- Retry-to-success
- Retry exhaustion and DLQ
- Manual dead-letter requeue
- Effect lease acquisition/completion
- Expired worker recovery
- Recurring schedule materialization

## Concurrency and lifecycle tests

- Fixed pool execution
- Backpressure at capacity
- Priority choice with one blocked worker
- Graceful in-flight draining
- Cooperative cancellation after timeout
- Separate producer process simulation
- Durable backlog larger than local capacity
- Runtime recovery of newly expired leases

## API and CLI tests

- FastAPI startup/shutdown lifespan
- HTTP submit and status retrieval
- CLI submit and show using a durable database

## Determinism

Tests either:

- Disable jitter
- Use very small bounded real-time delays
- Use events instead of arbitrary sleeps where possible
- Poll persisted state with explicit timeouts

## What remains for CI

GitHub Actions adds:

- Python 3.10, 3.11, 3.12, and 3.13
- Ruff linting
- Distribution build
- Twine metadata validation
