from __future__ import annotations

import random
import threading
import uuid
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any, Callable, Mapping

from .enums import JobState


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 3
    base_delay_seconds: float = 1.0
    max_delay_seconds: float = 60.0
    jitter: bool = True

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if self.base_delay_seconds < 0 or self.max_delay_seconds < 0:
            raise ValueError("retry delays cannot be negative")
        if self.base_delay_seconds > self.max_delay_seconds:
            raise ValueError("base_delay_seconds cannot exceed max_delay_seconds")

    def delay_for(self, completed_attempts: int, rng: random.Random | None = None) -> float:
        """Return capped exponential backoff using full jitter when enabled.

        completed_attempts=1 means the first attempt failed.
        """
        if completed_attempts < 1:
            raise ValueError("completed_attempts must be at least 1")
        cap = min(
            self.max_delay_seconds,
            self.base_delay_seconds * (2 ** (completed_attempts - 1)),
        )
        if not self.jitter:
            return cap
        source = rng or random
        return source.uniform(0.0, cap)


@dataclass(frozen=True)
class Job:
    id: str
    task_name: str
    payload: Mapping[str, Any]
    state: JobState
    priority: int
    run_at: datetime
    created_at: datetime
    updated_at: datetime
    attempt: int = 0
    retry_policy: RetryPolicy = field(default_factory=RetryPolicy)
    idempotency_key: str | None = None
    correlation_id: str | None = None
    result: Any = None
    error: str | None = None
    worker_id: str | None = None
    lease_expires_at: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        task_name: str,
        payload: Mapping[str, Any],
        now: datetime,
        run_at: datetime,
        priority: int = 0,
        retry_policy: RetryPolicy | None = None,
        idempotency_key: str | None = None,
        correlation_id: str | None = None,
        job_id: str | None = None,
    ) -> "Job":
        if not -100 <= priority <= 100:
            raise ValueError("priority must be between -100 and 100")
        return cls(
            id=job_id or str(uuid.uuid4()),
            task_name=task_name,
            payload=dict(payload),
            state=JobState.PENDING,
            priority=priority,
            run_at=run_at,
            created_at=now,
            updated_at=now,
            retry_policy=retry_policy or RetryPolicy(),
            idempotency_key=idempotency_key,
            correlation_id=correlation_id,
        )

    def evolve(self, **changes: Any) -> "Job":
        return replace(self, **changes)


@dataclass(frozen=True)
class DeadLetter:
    job_id: str
    task_name: str
    payload: Mapping[str, Any]
    attempts: int
    last_error: str
    dead_at: datetime


@dataclass(frozen=True)
class RecurringSchedule:
    id: str
    task_name: str
    payload: Mapping[str, Any]
    cron: str
    priority: int
    retry_policy: RetryPolicy
    next_run_at: datetime
    active: bool = True
    idempotency_prefix: str | None = None


class JobContext:
    """Context supplied to tasks.

    Tasks should periodically inspect ``cancel_requested`` during long work. Python
    threads cannot be killed safely, so graceful shutdown is cooperative.
    """

    def __init__(
        self,
        *,
        job: Job,
        worker_id: str,
        cancel_event: threading.Event,
        heartbeat: Callable[[], None],
        run_once: Callable[[str, Callable[[str], Any]], Any] | None = None,
    ) -> None:
        self.job = job
        self.worker_id = worker_id
        self._cancel_event = cancel_event
        self._heartbeat = heartbeat
        self._run_once = run_once

    @property
    def cancel_requested(self) -> bool:
        return self._cancel_event.is_set()

    def heartbeat(self) -> None:
        self._heartbeat()

    def raise_if_cancelled(self) -> None:
        if self.cancel_requested:
            raise InterruptedError("job cancelled by shutdown")

    @property
    def idempotency_key(self) -> str:
        return self.job.idempotency_key or self.job.id

    def run_once(self, effect_name: str, operation: Callable[[str], Any]) -> Any:
        """Execute a named side effect through the configured idempotency ledger.

        ``operation`` receives a stable effect key. Pass that key to downstream
        systems such as payment providers so retries return the original result.
        """
        if self._run_once is None:
            raise RuntimeError("idempotent effect execution is not configured")
        return self._run_once(effect_name, operation)
