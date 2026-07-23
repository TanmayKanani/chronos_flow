from __future__ import annotations

import threading
from datetime import datetime, timezone

import pytest

from chronosflow.clock import ManualClock, SystemClock
from chronosflow.exceptions import TaskNotRegistered
from chronosflow.models import Job, JobContext
from chronosflow.registry import TaskRegistry


def test_clocks_and_manual_advance() -> None:
    assert SystemClock().now().tzinfo is not None
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    clock = ManualClock(start)
    assert clock.now() == start
    assert clock.advance(seconds=5).second == 5


def test_job_validation_and_evolve() -> None:
    now = datetime.now(timezone.utc)
    with pytest.raises(ValueError):
        Job.create(task_name="x", payload={}, now=now, run_at=now, priority=101)
    job = Job.create(task_name="x", payload={}, now=now, run_at=now, job_id="fixed")
    assert job.evolve(error="changed").error == "changed"


def test_job_context_cooperative_cancellation_and_missing_effect_runner() -> None:
    now = datetime.now(timezone.utc)
    job = Job.create(task_name="x", payload={}, now=now, run_at=now)
    event = threading.Event()
    context = JobContext(job=job, worker_id="w", cancel_event=event, heartbeat=lambda: None)
    assert not context.cancel_requested
    assert context.idempotency_key == job.id
    context.heartbeat()
    with pytest.raises(RuntimeError):
        context.run_once("x", lambda key: key)
    event.set()
    with pytest.raises(InterruptedError):
        context.raise_if_cancelled()


def test_registry_registration_errors_and_names() -> None:
    registry = TaskRegistry()
    with pytest.raises(ValueError):
        registry.register(" ", lambda context, payload: None)

    @registry.register("b")
    def b(context, payload):
        return None

    registry.register("a", lambda context, payload: None)
    assert registry.names() == ("a", "b")
    with pytest.raises(ValueError):
        registry.register("a", lambda context, payload: None)
    with pytest.raises(TaskNotRegistered):
        registry.get("missing")
