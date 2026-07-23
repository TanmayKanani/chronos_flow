from datetime import datetime, timedelta, timezone

import pytest

from chronosflow.exceptions import BackpressureError
from chronosflow.queueing import BoundedDelayPriorityQueue


def test_higher_priority_wins_when_jobs_are_due_together() -> None:
    queue = BoundedDelayPriorityQueue(5)
    due = datetime.now(timezone.utc) - timedelta(seconds=1)
    queue.put("low", run_at=due, priority=1)
    queue.put("high", run_at=due, priority=99)
    assert queue.get(timeout=0.1) == "high"
    assert queue.get(timeout=0.1) == "low"


def test_backpressure_raises_when_queue_is_full() -> None:
    queue = BoundedDelayPriorityQueue(1)
    future = datetime.now(timezone.utc) + timedelta(hours=1)
    queue.put("first", run_at=future, priority=0)
    with pytest.raises(BackpressureError):
        queue.put("second", run_at=future, priority=0, timeout=0)


def test_remove_and_discard_close() -> None:
    queue = BoundedDelayPriorityQueue(2)
    due = datetime.now(timezone.utc)
    queue.put("one", run_at=due, priority=0)
    assert queue.remove("one")
    queue.close(discard=True)
    assert queue.get(timeout=0.01) is None


def test_get_times_out_when_only_future_job_exists() -> None:
    queue = BoundedDelayPriorityQueue(2)
    queue.put(
        "later",
        run_at=datetime.now(timezone.utc) + timedelta(seconds=0.2),
        priority=0,
    )
    assert queue.get(timeout=0.01) is None


def test_duplicate_put_is_ignored_and_close_drains_due_item() -> None:
    queue = BoundedDelayPriorityQueue(2)
    due = datetime.now(timezone.utc) - timedelta(seconds=1)
    queue.put("one", run_at=due, priority=0)
    queue.put("one", run_at=due, priority=0)
    assert queue.qsize == 1
    assert queue.maxsize == 2
    queue.close()
    assert queue.get(timeout=0.01) == "one"
    assert queue.get(timeout=0.01) is None
