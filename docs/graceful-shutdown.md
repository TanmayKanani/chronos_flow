# Graceful Shutdown

## Required semantics

A safe shutdown should not:

- Accept work that will immediately be abandoned
- Lose delayed or queued jobs
- Terminate an in-flight database transaction unexpectedly
- Wait forever on a stuck task

## ChronosFlow sequence

```text
RUNNING
  -> reject new submissions
  -> stop cron materialization
  -> stop claiming new jobs
  -> clear local queue only
  -> preserve PENDING/RETRYING rows in SQLite
  -> wait for in-flight handlers
  -> on timeout, set cooperative cancellation event
```

## Why “force kill the thread” is not implemented

Python cannot safely terminate an arbitrary thread. Killing one while it holds a lock or database transaction can corrupt application state. ChronosFlow exposes the honest mechanism:

```python
context.cancel_requested
context.raise_if_cancelled()
```

For hard isolation, run each task in a child process or container and terminate that execution unit at the OS level.

## Shutdown report

`ShutdownReport` includes:

- Whether shutdown was graceful
- In-flight work remaining at timeout
- Pending durable jobs preserved
- Total elapsed time
