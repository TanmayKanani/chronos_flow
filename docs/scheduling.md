# Delayed and Cron Scheduling

## Delayed jobs

A delayed job is persisted with a future `run_at`. The future heap sleeps until the earliest timestamp. Adding a newer earlier job wakes waiting consumers through a condition variable.

## Cron grammar

ChronosFlow supports five fields:

```text
minute hour day-of-month month day-of-week
```

Supported syntax:

- `*` wildcard
- `*/5` step
- `1,15,30` list
- `9-17` range
- `1-10/2` stepped range

Day of week uses `0` or `7` for Sunday. Times are UTC. When both day-of-month and day-of-week are restricted, traditional cron OR semantics apply.

## Durable recurring schedules

A recurring schedule stores `next_run_at`. The scheduler thread atomically:

1. Finds a due schedule.
2. Creates one concrete job occurrence.
3. Advances `next_run_at` to the next cron match.

An optional `idempotency_prefix` generates keys using the scheduled timestamp, preventing the same occurrence from being created twice after a retry or restart.

## Overlap behavior

Occurrences are independent jobs. If one occurrence runs longer than the cron interval, a later occurrence may also execute. A production extension can add policies such as:

- Allow overlap
- Skip while running
- Replace previous
- Queue only one missed occurrence
