# Idempotency and Delivery Semantics

## Two levels of idempotency

### Submission idempotency

A job can have an `idempotency_key`. SQLite enforces uniqueness. Repeating the same submission returns the original job rather than creating another.

Typical key:

```text
checkout:customer-8:cart-version-14
```

### Side-effect idempotency

A handler can use:

```python
context.run_once("capture-payment", operation)
```

The effect key is:

```text
<job idempotency key or job id>:capture-payment
```

The effect ledger records `IN_PROGRESS` with a lease, or `COMPLETED` with the result. A normal retry receives the stored result. If the operation raises, ChronosFlow releases the local effect lease immediately so the next attempt can retry with the same downstream key.

## The unavoidable crash window

Consider:

1. Worker charges an external card.
2. External provider returns success.
3. Worker process dies before local effect completion is committed.

A local database cannot know whether the external charge happened. Therefore, `operation` receives the stable effect key and must pass it to the downstream service. A payment gateway that honors that key will return the original charge instead of charging twice.

This is why “exactly once” is usually implemented as:

```text
at-least-once delivery + idempotent receiver
```

## Effect leases

If a worker is currently performing an effect, another attempt sees `BUSY`. If the lease expires, another worker can acquire it. This prevents permanent blocking while preserving a recovery path.
