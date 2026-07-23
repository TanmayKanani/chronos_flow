from datetime import datetime, timedelta, timezone

import pytest

from chronosflow.enums import JobState
from chronosflow.models import Job, RecurringSchedule, RetryPolicy


def test_expired_worker_lease_is_recovered_for_retry(store) -> None:
    now = datetime.now(timezone.utc)
    job = Job.create(
        task_name="x",
        payload={},
        now=now,
        run_at=now,
        retry_policy=RetryPolicy(max_attempts=2, base_delay_seconds=0, max_delay_seconds=0),
    )
    store.add_job(job)
    claimed = store.claim_job(
        job.id,
        worker_id="dead-worker",
        now=now,
        lease_expires_at=now - timedelta(seconds=1),
    )
    assert claimed is not None
    recovered = store.recover_expired_leases(now=now)
    assert recovered[0].state is JobState.RETRYING
    assert recovered[0].worker_id is None


def test_recurring_schedule_materializes_durable_job(store) -> None:
    now = datetime(2026, 7, 23, 10, 0, tzinfo=timezone.utc)
    schedule = RecurringSchedule(
        id="schedule-1",
        task_name="report",
        payload={"team": "platform"},
        cron="*/5 * * * *",
        priority=5,
        retry_policy=RetryPolicy(),
        next_run_at=now,
        idempotency_prefix="report",
    )
    store.add_schedule(schedule)
    created = store.materialize_due_schedules(now=now)
    assert len(created) == 1
    assert created[0].idempotency_key == f"report:{now.isoformat()}"
    assert store.list_schedules()[0].next_run_at == now + timedelta(minutes=5)


def test_dead_letter_can_be_manually_requeued(store) -> None:
    now = datetime.now(timezone.utc)
    job = Job.create(
        task_name="x",
        payload={},
        now=now,
        run_at=now,
        retry_policy=RetryPolicy(max_attempts=1),
    )
    store.add_job(job)
    store.claim_job(job.id, worker_id="w", now=now, lease_expires_at=now + timedelta(seconds=1))
    store.transition(job.id, source=JobState.RUNNING, target=JobState.FAILED, now=now, error="bad")
    store.transition(job.id, source=JobState.FAILED, target=JobState.DEAD, now=now)
    requeued = store.requeue_dead_letter(job.id, now=now)
    assert requeued.state is JobState.RETRYING
    assert requeued.attempt == 0
    assert store.list_dead_letters() == []


def test_store_listing_idempotency_and_invalid_operations(store) -> None:
    from chronosflow.exceptions import InvalidStateTransition, JobNotFound

    now = datetime.now(timezone.utc)
    first = Job.create(
        task_name="a",
        payload={"x": 1},
        now=now,
        run_at=now,
        idempotency_key="same-request",
    )
    stored = store.add_job(first)
    duplicate = Job.create(
        task_name="a",
        payload={"x": 2},
        now=now,
        run_at=now,
        idempotency_key="same-request",
    )
    assert store.add_job(duplicate).id == stored.id
    assert store.find_by_idempotency_key("same-request").id == stored.id
    assert store.find_by_idempotency_key("absent") is None
    assert store.list_jobs(states=[JobState.PENDING], limit=5)[0].id == stored.id
    assert store.dispatchable_jobs()[0].id == stored.id
    with pytest.raises(JobNotFound):
        store.get_job("missing")
    with pytest.raises(InvalidStateTransition):
        store.transition(
            stored.id,
            source=JobState.RUNNING,
            target=JobState.SUCCEEDED,
            now=now,
        )
    claimed = store.claim_job(
        stored.id,
        worker_id="w",
        now=now,
        lease_expires_at=now + timedelta(seconds=1),
    )
    assert claimed is not None
    assert store.claim_job(
        stored.id,
        worker_id="w2",
        now=now,
        lease_expires_at=now + timedelta(seconds=1),
    ) is None
    assert store.heartbeat(
        stored.id,
        "w",
        lease_expires_at=now + timedelta(seconds=2),
    )
    assert not store.heartbeat(
        stored.id,
        "wrong",
        lease_expires_at=now + timedelta(seconds=2),
    )
    with pytest.raises(InvalidStateTransition):
        store.cancel(stored.id, now=now)


def test_effect_ledger_completed_busy_expired_and_lost_owner(store) -> None:
    now = datetime.now(timezone.utc)
    status, result = store.acquire_effect(
        "effect-1",
        owner="owner-1",
        now=now,
        lease_expires_at=now + timedelta(seconds=10),
    )
    assert (status, result) == ("ACQUIRED", None)
    assert store.acquire_effect(
        "effect-1",
        owner="owner-2",
        now=now,
        lease_expires_at=now + timedelta(seconds=10),
    )[0] == "BUSY"
    store.complete_effect("effect-1", owner="owner-1", result={"ok": True}, now=now)
    assert store.acquire_effect(
        "effect-1",
        owner="owner-3",
        now=now,
        lease_expires_at=now + timedelta(seconds=10),
    ) == ("COMPLETED", {"ok": True})

    store.acquire_effect(
        "effect-2",
        owner="expired",
        now=now,
        lease_expires_at=now - timedelta(seconds=1),
    )
    assert store.acquire_effect(
        "effect-2",
        owner="replacement",
        now=now,
        lease_expires_at=now + timedelta(seconds=1),
    )[0] == "ACQUIRED"
    with pytest.raises(RuntimeError):
        store.complete_effect("effect-2", owner="wrong", result=True, now=now)


def test_expired_last_attempt_goes_directly_to_dlq(store) -> None:
    now = datetime.now(timezone.utc)
    job = Job.create(
        task_name="x",
        payload={},
        now=now,
        run_at=now,
        retry_policy=RetryPolicy(max_attempts=1),
    )
    store.add_job(job)
    store.claim_job(
        job.id,
        worker_id="dead",
        now=now,
        lease_expires_at=now - timedelta(seconds=1),
    )
    recovered = store.recover_expired_leases(now=now)
    assert recovered[0].state is JobState.DEAD
    assert store.list_dead_letters()[0].job_id == job.id


def test_effect_can_be_abandoned_only_by_owner(store) -> None:
    now = datetime.now(timezone.utc)
    store.acquire_effect(
        "abandon-me",
        owner="owner",
        now=now,
        lease_expires_at=now + timedelta(seconds=10),
    )
    assert not store.abandon_effect("abandon-me", owner="other")
    assert store.abandon_effect("abandon-me", owner="owner")
    assert store.acquire_effect(
        "abandon-me",
        owner="new-owner",
        now=now,
        lease_expires_at=now + timedelta(seconds=10),
    )[0] == "ACQUIRED"
