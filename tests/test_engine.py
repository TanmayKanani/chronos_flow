from __future__ import annotations

import threading
import time
from datetime import datetime, timedelta, timezone

import pytest

from chronosflow import RetryPolicy, SchedulerEngine, SQLiteJobStore, TaskRegistry
from chronosflow.enums import JobState
from chronosflow.exceptions import BackpressureError


def make_engine(store, registry, **overrides):
    options = dict(
        store=store,
        registry=registry,
        workers=2,
        max_pending_jobs=20,
        lease_seconds=2,
        heartbeat_interval_seconds=0.1,
        scheduler_poll_seconds=0.02,
    )
    options.update(overrides)
    return SchedulerEngine(**options)


def test_successful_job_is_persisted(store, registry) -> None:
    @registry.register("add")
    def add(context, payload):
        return payload["a"] + payload["b"]

    engine = make_engine(store, registry)
    engine.start()
    job = engine.submit("add", {"a": 3, "b": 4})
    finished = engine.wait_for(job.id)
    report = engine.shutdown()

    assert finished.state is JobState.SUCCEEDED
    assert finished.result == 7
    assert finished.attempt == 1
    assert report.graceful


def test_failed_job_retries_then_succeeds(store, registry) -> None:
    attempts = 0

    @registry.register("flaky")
    def flaky(context, payload):
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise RuntimeError("temporary outage")
        return "ok"

    engine = make_engine(store, registry)
    engine.start()
    job = engine.submit(
        "flaky",
        retry_policy=RetryPolicy(
            max_attempts=3,
            base_delay_seconds=0.01,
            max_delay_seconds=0.01,
            jitter=False,
        ),
    )
    finished = engine.wait_for(job.id)
    engine.shutdown()

    assert finished.state is JobState.SUCCEEDED
    assert finished.attempt == 3
    assert attempts == 3


def test_exhausted_job_moves_to_dead_letter_queue(store, registry) -> None:
    @registry.register("always_fail")
    def always_fail(context, payload):
        raise ValueError("permanent failure")

    engine = make_engine(store, registry)
    engine.start()
    job = engine.submit(
        "always_fail",
        retry_policy=RetryPolicy(
            max_attempts=2,
            base_delay_seconds=0,
            max_delay_seconds=0,
            jitter=False,
        ),
    )
    finished = engine.wait_for(job.id)
    letters = store.list_dead_letters()
    engine.shutdown()

    assert finished.state is JobState.DEAD
    assert finished.attempt == 2
    assert letters[0].job_id == job.id
    assert "permanent failure" in letters[0].last_error


def test_submission_idempotency_returns_same_job(store, registry) -> None:
    gate = threading.Event()

    @registry.register("hold")
    def hold(context, payload):
        gate.wait(1)
        return "done"

    engine = make_engine(store, registry)
    engine.start()
    first = engine.submit("hold", idempotency_key="order-42")
    second = engine.submit("hold", idempotency_key="order-42")
    gate.set()
    engine.wait_for(first.id)
    engine.shutdown()
    assert first.id == second.id


def test_run_once_prevents_duplicate_side_effect_during_retry(store, registry) -> None:
    side_effect_count = 0
    handler_attempt = 0

    @registry.register("charge")
    def charge(context, payload):
        nonlocal side_effect_count, handler_attempt
        handler_attempt += 1

        def payment_gateway(idempotency_key: str):
            nonlocal side_effect_count
            side_effect_count += 1
            return {"payment_id": "pay_123", "key": idempotency_key}

        result = context.run_once("payment", payment_gateway)
        if handler_attempt == 1:
            raise RuntimeError("crashed after payment response")
        return result

    engine = make_engine(store, registry)
    engine.start()
    job = engine.submit(
        "charge",
        idempotency_key="checkout-9001",
        retry_policy=RetryPolicy(
            max_attempts=2,
            base_delay_seconds=0,
            max_delay_seconds=0,
            jitter=False,
        ),
    )
    finished = engine.wait_for(job.id)
    engine.shutdown()

    assert finished.state is JobState.SUCCEEDED
    assert side_effect_count == 1
    assert handler_attempt == 2
    assert finished.result["payment_id"] == "pay_123"


def test_capacity_applies_backpressure(store, registry) -> None:
    gate = threading.Event()

    @registry.register("block")
    def block(context, payload):
        gate.wait(2)
        return True

    engine = make_engine(store, registry, workers=1, max_pending_jobs=1)
    engine.start()
    first = engine.submit("block")
    with pytest.raises(BackpressureError):
        engine.submit("block", timeout=0)
    gate.set()
    engine.wait_for(first.id)
    engine.shutdown()


def test_delayed_job_does_not_run_early(store, registry) -> None:
    ran_at = None

    @registry.register("delayed")
    def delayed(context, payload):
        nonlocal ran_at
        ran_at = datetime.now(timezone.utc)
        return True

    engine = make_engine(store, registry)
    engine.start()
    before = datetime.now(timezone.utc)
    job = engine.submit("delayed", delay_seconds=0.08)
    time.sleep(0.02)
    assert engine.get(job.id).state is JobState.PENDING
    engine.wait_for(job.id)
    engine.shutdown()
    assert ran_at is not None
    assert ran_at >= before + timedelta(seconds=0.06)


def test_graceful_shutdown_drains_inflight_job(store, registry) -> None:
    started = threading.Event()

    @registry.register("short")
    def short(context, payload):
        started.set()
        time.sleep(0.08)
        return "done"

    engine = make_engine(store, registry, workers=1)
    engine.start()
    job = engine.submit("short")
    assert started.wait(1)
    report = engine.shutdown(timeout=1, drain=True)

    assert report.graceful
    assert store.get_job(job.id).state is JobState.SUCCEEDED


def test_priority_order_with_single_worker(store, registry) -> None:
    gate = threading.Event()
    order: list[str] = []

    @registry.register("record")
    def record(context, payload):
        if payload["name"] == "blocker":
            gate.wait(1)
        order.append(payload["name"])
        return payload["name"]

    engine = make_engine(store, registry, workers=1)
    engine.start()
    blocker = engine.submit("record", {"name": "blocker"}, priority=0)
    time.sleep(0.03)
    low = engine.submit("record", {"name": "low"}, priority=1)
    high = engine.submit("record", {"name": "high"}, priority=90)
    gate.set()
    engine.wait_for(blocker.id)
    engine.wait_for(low.id)
    engine.wait_for(high.id)
    engine.shutdown()

    assert order == ["blocker", "high", "low"]


def test_engine_validates_configuration(store, registry) -> None:
    with pytest.raises(ValueError):
        make_engine(store, registry, workers=0)
    with pytest.raises(ValueError):
        make_engine(store, registry, workers=2, max_pending_jobs=1)
    with pytest.raises(ValueError):
        make_engine(store, registry, lease_seconds=1, heartbeat_interval_seconds=1)


def test_start_is_idempotent_and_shutdown_rejects_new_work(store, registry) -> None:
    @registry.register("ok")
    def ok(context, payload):
        return True

    engine = make_engine(store, registry)
    engine.start()
    engine.start()
    engine.shutdown()
    from chronosflow.exceptions import EngineShuttingDown

    with pytest.raises(EngineShuttingDown):
        engine.submit("ok")
    with pytest.raises(EngineShuttingDown):
        engine.schedule_cron("ok", "* * * * *")
    with pytest.raises(EngineShuttingDown):
        engine.requeue_dead_letter("missing")


def test_cancel_pending_delayed_job_releases_capacity(store, registry) -> None:
    @registry.register("ok")
    def ok(context, payload):
        return True

    engine = make_engine(store, registry, workers=1, max_pending_jobs=1)
    engine.start()
    job = engine.submit("ok", delay_seconds=60)
    cancelled = engine.cancel(job.id)
    replacement = engine.submit("ok")
    assert cancelled.state is JobState.CANCELLED
    assert engine.wait_for(replacement.id).state is JobState.SUCCEEDED
    engine.shutdown()


def test_wait_for_timeout_and_invalid_schedule_arguments(store, registry) -> None:
    @registry.register("ok")
    def ok(context, payload):
        return True

    engine = make_engine(store, registry)
    engine.start()
    job = engine.submit("ok", delay_seconds=10)
    with pytest.raises(TimeoutError):
        engine.wait_for(job.id, timeout=0.01, interval=0.001)
    with pytest.raises(ValueError):
        engine.submit(
            "ok",
            run_at=datetime.now(timezone.utc),
            delay_seconds=1,
        )
    engine.cancel(job.id)
    engine.shutdown()


def test_naive_run_at_is_converted_to_utc(store, registry) -> None:
    @registry.register("ok")
    def ok(context, payload):
        return True

    engine = make_engine(store, registry)
    naive = datetime.now().replace(microsecond=0)
    job = engine.submit("ok", run_at=naive)
    assert job.run_at.tzinfo is not None
    engine.start()
    engine.wait_for(job.id)
    engine.shutdown()


def test_manual_requeue_through_engine(store, registry) -> None:
    should_fail = True

    @registry.register("sometimes")
    def sometimes(context, payload):
        if should_fail:
            raise RuntimeError("first version broken")
        return "fixed"

    engine = make_engine(store, registry)
    engine.start()
    job = engine.submit(
        "sometimes",
        retry_policy=RetryPolicy(
            max_attempts=1,
            base_delay_seconds=0,
            max_delay_seconds=0,
            jitter=False,
        ),
    )
    assert engine.wait_for(job.id).state is JobState.DEAD
    should_fail = False
    requeued = engine.requeue_dead_letter(job.id)
    assert requeued.state is JobState.RETRYING
    assert engine.wait_for(job.id).state is JobState.SUCCEEDED
    engine.shutdown()


def test_non_draining_shutdown_requests_cooperative_cancellation(store, registry) -> None:
    started = threading.Event()

    @registry.register("cooperative")
    def cooperative(context, payload):
        started.set()
        while True:
            context.raise_if_cancelled()
            time.sleep(0.005)

    engine = make_engine(store, registry, workers=1)
    engine.start()
    job = engine.submit(
        "cooperative",
        retry_policy=RetryPolicy(
            max_attempts=1,
            base_delay_seconds=0,
            max_delay_seconds=0,
            jitter=False,
        ),
    )
    assert started.wait(1)
    report = engine.shutdown(timeout=0.01, drain=False)
    deadline = time.monotonic() + 1
    while time.monotonic() < deadline and store.get_job(job.id).state is JobState.RUNNING:
        time.sleep(0.01)
    assert not report.graceful
    assert store.get_job(job.id).state is JobState.DEAD


def test_running_pool_discovers_job_inserted_by_separate_producer(tmp_path) -> None:
    database = tmp_path / "shared.db"
    worker_store = SQLiteJobStore(database)
    producer_store = SQLiteJobStore(database)
    worker_registry = TaskRegistry()
    producer_registry = TaskRegistry()

    @worker_registry.register("external.echo")
    def worker_handler(context, payload):
        return payload

    @producer_registry.register("external.echo")
    def producer_placeholder(context, payload):
        return payload

    worker = make_engine(
        worker_store,
        worker_registry,
        workers=1,
        scheduler_poll_seconds=0.01,
    )
    worker.start()

    # This engine simulates a separate CLI/API process. It persists the job but
    # never starts workers or shares the worker's in-memory queue.
    producer = make_engine(producer_store, producer_registry, workers=1)
    job = producer.submit("external.echo", {"source": "separate-process"})

    finished = worker.wait_for(job.id, timeout=2)
    worker.shutdown()
    assert finished.state is JobState.SUCCEEDED
    assert finished.result == {"source": "separate-process"}


def test_schedule_cron_persists_next_occurrence(store, registry) -> None:
    @registry.register("scheduled")
    def scheduled(context, payload):
        return payload

    engine = make_engine(store, registry)
    schedule = engine.schedule_cron(
        "scheduled",
        "*/5 * * * *",
        {"kind": "rollup"},
        priority=7,
        idempotency_prefix="rollup",
        schedule_id="rollup-schedule",
    )
    assert schedule.id == "rollup-schedule"
    assert schedule.next_run_at > datetime.now(timezone.utc)
    assert store.list_schedules()[0].priority == 7
    engine.shutdown()


def test_scheduler_materializes_due_schedule_and_executes(store, registry) -> None:
    from chronosflow.models import RecurringSchedule

    executed = threading.Event()

    @registry.register("cron.echo")
    def cron_echo(context, payload):
        executed.set()
        return payload

    now = datetime.now(timezone.utc)
    store.add_schedule(
        RecurringSchedule(
            id="due-now",
            task_name="cron.echo",
            payload={"from": "cron"},
            cron="*/5 * * * *",
            priority=30,
            retry_policy=RetryPolicy(),
            next_run_at=now,
            idempotency_prefix="cron-echo",
        )
    )
    engine = make_engine(store, registry, scheduler_poll_seconds=0.01)
    engine.start()
    assert executed.wait(2)
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        jobs = store.list_jobs(states=[JobState.SUCCEEDED], limit=10)
        if jobs:
            break
        time.sleep(0.01)
    engine.shutdown()
    assert jobs[0].result == {"from": "cron"}


def test_running_pool_recovers_lease_that_expires_during_runtime(tmp_path) -> None:
    database = tmp_path / "lease-runtime.db"
    store = SQLiteJobStore(database)
    registry = TaskRegistry()

    @registry.register("recover.me")
    def recover_me(context, payload):
        return "recovered"

    engine = make_engine(
        store,
        registry,
        workers=1,
        scheduler_poll_seconds=0.01,
        lease_seconds=2,
        heartbeat_interval_seconds=0.1,
    )
    engine.start()

    now = datetime.now(timezone.utc)
    from chronosflow.models import Job

    job = Job.create(
        task_name="recover.me",
        payload={},
        now=now,
        run_at=now,
        retry_policy=RetryPolicy(max_attempts=2),
    )
    store.add_job(job)
    claimed = store.claim_job(
        job.id,
        worker_id="crashed-process",
        now=now,
        lease_expires_at=now - timedelta(seconds=1),
    )
    assert claimed is not None
    finished = engine.wait_for(job.id, timeout=2)
    engine.shutdown()
    assert finished.state is JobState.SUCCEEDED
    assert finished.attempt == 2



def test_engine_starts_with_backlog_larger_than_local_capacity(tmp_path) -> None:
    from chronosflow.models import Job

    database = tmp_path / "large-backlog.db"
    store = SQLiteJobStore(database)
    registry = TaskRegistry()

    @registry.register("x")
    def x(context, payload):
        return payload["index"]

    now = datetime.now(timezone.utc)
    jobs = []
    for index in range(4):
        job = Job.create(
            task_name="x",
            payload={"index": index},
            now=now,
            run_at=now,
        )
        store.add_job(job)
        jobs.append(job)

    engine = make_engine(store, registry, workers=1, max_pending_jobs=1, scheduler_poll_seconds=0.01)
    engine.start()
    for job in jobs:
        assert engine.wait_for(job.id, timeout=3).state is JobState.SUCCEEDED
    engine.shutdown()


def test_failed_external_effect_releases_lease_for_immediate_retry(store, registry) -> None:
    calls = 0

    @registry.register("effect.flaky")
    def effect_flaky(context, payload):
        def external_call(stable_key: str):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise ConnectionError("provider unavailable")
            return {"ok": True, "key": stable_key}

        return context.run_once("provider-call", external_call)

    engine = make_engine(store, registry)
    engine.start()
    job = engine.submit(
        "effect.flaky",
        idempotency_key="effect-retry-1",
        retry_policy=RetryPolicy(
            max_attempts=2,
            base_delay_seconds=0,
            max_delay_seconds=0,
            jitter=False,
        ),
    )
    finished = engine.wait_for(job.id)
    engine.shutdown()
    assert finished.state is JobState.SUCCEEDED
    assert finished.attempt == 2
    assert calls == 2
