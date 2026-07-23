# Job State Machine

## States

| State | Meaning |
|---|---|
| `PENDING` | Accepted and awaiting its first execution |
| `RUNNING` | Claimed by a worker with an active lease |
| `SUCCEEDED` | Handler returned successfully; terminal |
| `FAILED` | The latest attempt failed; transient decision state |
| `RETRYING` | Failure was accepted for retry at a future time |
| `DEAD` | Retry budget exhausted; terminal and copied to DLQ |
| `CANCELLED` | Cancelled before execution; terminal |

## Why keep `FAILED`?

A simpler model can jump directly from `RUNNING` to `RETRYING`. ChronosFlow records `FAILED` explicitly because it separates two decisions:

1. **Execution outcome:** the attempt failed.
2. **Policy outcome:** retry or dead-letter.

That separation is useful for audit logs, metrics, testing, and interview discussion.

## Transition table

| From | Allowed targets |
|---|---|
| `PENDING` | `RUNNING`, `CANCELLED` |
| `RUNNING` | `SUCCEEDED`, `FAILED` |
| `FAILED` | `RETRYING`, `DEAD` |
| `RETRYING` | `RUNNING`, `CANCELLED` |
| Terminal states | None |

Invalid transitions raise `InvalidStateTransition`.

## Attempt counting

`attempt` increments only when a worker successfully claims a job. A queued retry that never runs does not consume an attempt.

## Lease-expiry recovery

Recovery is an atomic compound operation equivalent to:

```text
RUNNING -> FAILED -> RETRYING
```

or:

```text
RUNNING -> FAILED -> DEAD
```

The final persisted state is written in one recovery transaction so no second worker can claim an intermediate record.
