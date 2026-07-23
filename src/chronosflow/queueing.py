from __future__ import annotations

import heapq
import itertools
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone

from .exceptions import BackpressureError


@dataclass(order=True)
class _FutureEntry:
    run_at_timestamp: float
    sequence: int
    negative_priority: int = field(compare=False)
    job_id: str = field(compare=False)


@dataclass(order=True)
class _ReadyEntry:
    negative_priority: int
    sequence: int
    job_id: str = field(compare=False)


class BoundedDelayPriorityQueue:
    """Thread-safe delayed priority queue built from two heaps.

    The future heap orders jobs by execution time. Once due, jobs are promoted
    into the ready heap, which orders by priority and then FIFO sequence. This
    avoids an O(n) scan on every dequeue while preserving the intuitive rule:
    time gates eligibility; priority chooses among eligible jobs.
    """

    def __init__(self, maxsize: int) -> None:
        if maxsize < 1:
            raise ValueError("maxsize must be at least 1")
        self._maxsize = maxsize
        self._future: list[_FutureEntry] = []
        self._ready: list[_ReadyEntry] = []
        self._condition = threading.Condition()
        self._sequence = itertools.count()
        self._closed = False
        self._ids: set[str] = set()

    def put(
        self,
        job_id: str,
        *,
        run_at: datetime,
        priority: int,
        timeout: float | None = None,
    ) -> None:
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._condition:
            if job_id in self._ids:
                return
            while self._size_unlocked() >= self._maxsize and not self._closed:
                if deadline is None:
                    self._condition.wait()
                    continue
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise BackpressureError("job queue is full")
                self._condition.wait(remaining)
            if self._closed:
                raise RuntimeError("queue is closed")
            sequence = next(self._sequence)
            timestamp = run_at.timestamp()
            now = datetime.now(timezone.utc).timestamp()
            if timestamp <= now:
                heapq.heappush(self._ready, _ReadyEntry(-priority, sequence, job_id))
            else:
                heapq.heappush(
                    self._future,
                    _FutureEntry(timestamp, sequence, -priority, job_id),
                )
            self._ids.add(job_id)
            self._condition.notify_all()

    def get(self, *, timeout: float | None = None) -> str | None:
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._condition:
            while True:
                self._promote_due_unlocked()
                if self._ready:
                    selected = heapq.heappop(self._ready)
                    self._ids.discard(selected.job_id)
                    self._condition.notify_all()
                    return selected.job_id
                if self._closed and not self._future:
                    return None
                wait_for = self._next_wait_unlocked(deadline)
                if wait_for is not None and wait_for <= 0:
                    return None
                self._condition.wait(wait_for)

    def _promote_due_unlocked(self) -> None:
        now = datetime.now(timezone.utc).timestamp()
        while self._future and self._future[0].run_at_timestamp <= now:
            entry = heapq.heappop(self._future)
            heapq.heappush(
                self._ready,
                _ReadyEntry(entry.negative_priority, entry.sequence, entry.job_id),
            )

    def _next_wait_unlocked(self, deadline: float | None) -> float | None:
        waits: list[float] = []
        if self._future:
            waits.append(
                max(0.0, self._future[0].run_at_timestamp - datetime.now(timezone.utc).timestamp())
            )
        if deadline is not None:
            waits.append(max(0.0, deadline - time.monotonic()))
        return min(waits) if waits else None

    def remove(self, job_id: str) -> bool:
        with self._condition:
            if job_id not in self._ids:
                return False
            self._future = [entry for entry in self._future if entry.job_id != job_id]
            self._ready = [entry for entry in self._ready if entry.job_id != job_id]
            heapq.heapify(self._future)
            heapq.heapify(self._ready)
            self._ids.remove(job_id)
            self._condition.notify_all()
            return True

    def close(self, *, discard: bool = False) -> None:
        with self._condition:
            self._closed = True
            if discard:
                self._future.clear()
                self._ready.clear()
                self._ids.clear()
            self._condition.notify_all()

    def _size_unlocked(self) -> int:
        return len(self._future) + len(self._ready)

    @property
    def qsize(self) -> int:
        with self._condition:
            return self._size_unlocked()

    @property
    def maxsize(self) -> int:
        return self._maxsize
