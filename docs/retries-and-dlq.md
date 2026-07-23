# Retries and Dead-Letter Queue

## Exponential backoff

For completed failed attempt `n`:

```text
cap(n) = min(max_delay, base_delay × 2^(n-1))
```

When jitter is disabled, the retry delay is `cap(n)`. When enabled, ChronosFlow uses full jitter:

```text
delay ~ Uniform(0, cap(n))
```

## Why jitter matters

If 10,000 jobs fail because one dependency is unavailable and every job retries exactly 30 seconds later, the dependency receives another synchronized spike. Jitter spreads retries across the interval.

## What should be retried?

Good retry candidates:

- Temporary network failure
- HTTP 429 or 503
- Database deadlock
- Short-lived dependency outage

Poor retry candidates:

- Invalid payload
- Authentication failure
- Missing required business data
- Deterministic programming bug

A production extension would support exception classifiers and non-retryable error types.

## Dead-letter queue

After the last allowed attempt, ChronosFlow:

1. Transitions `FAILED -> DEAD`.
2. Stores task name, payload, attempt count, error, and death time.
3. Releases admission capacity.
4. Exposes manual requeue through Python, CLI, and HTTP.

Manual requeue resets attempts to zero. This is deliberate: an operator is asserting that the underlying problem has been corrected.
