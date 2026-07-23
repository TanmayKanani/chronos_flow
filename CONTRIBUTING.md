# Contributing

## Setup

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[dev,api]"
```

## Before a pull request

```bash
pytest --cov=chronosflow --cov-report=term-missing
ruff check .
```

## Design rules

- SQLite remains the source of truth; the local heap is reconstructable.
- Every lifecycle change must be conditional and tested.
- New retry behavior must document idempotency implications.
- Avoid hidden unbounded queues.
- Do not claim exactly-once external effects.
- Preserve Python 3.10 compatibility.

## Commit examples

```text
feat: add per-tenant concurrency limits
fix: prevent duplicate cron materialization
perf: replace cancellation scan with indexed entries
test: cover expired effect lease recovery
docs: explain delivery semantics
```
