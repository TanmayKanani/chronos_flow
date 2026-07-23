# Failure Matrix

| Failure point | Durable state | Recovery behavior | Duplicate risk |
|---|---|---|---|
| Before job insert | No job | Producer may retry submission | Removed by submission key |
| After insert, before local enqueue | `PENDING` | Polling/startup rehydrates | No execution yet |
| Two workers dequeue same ID | `PENDING/RETRYING` | One atomic claim succeeds | Prevented at claim |
| Worker dies just after claim | `RUNNING` with lease | Lease expiry moves to retry/dead | Possible new attempt; handler must be idempotent |
| External operation raises | Effect lease released; job `FAILED` | Retry calls downstream with the same stable key | Controlled by downstream idempotency |
| Handler raises after `run_once` completion | Effect `COMPLETED` | Retry receives stored result | Prevented locally |
| Process dies after remote side effect, before local effect completion | Effect `IN_PROGRESS` until lease expiry | Retry reacquires | Downstream must honor stable key |
| Process dies after job success commit | `SUCCEEDED` | Terminal | Prevented |
| Shutdown with queued jobs | `PENDING/RETRYING` | Next start/poll rehydrates | Prevented by claim |
| Scheduler dies after occurrence insert, before advancing schedule | Transaction rolls back | Occurrence rematerialized | Unique occurrence key prevents duplicate |
| Scheduler dies after atomic occurrence transaction | Job and next time committed | Normal processing | Prevented |
