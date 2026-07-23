from __future__ import annotations

import logging
import random
import threading
import time
import traceback
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Mapping

from .clock import Clock, SystemClock
from .cron import CronExpression
from .enums import JobState
from .exceptions import BackpressureError, EngineShuttingDown
from .models import Job, JobContext, RecurringSchedule, RetryPolicy
from .queueing import BoundedDelayPriorityQueue
from .registry import TaskRegistry
from .store import SQLiteJobStore, new_schedule_id

logger = logging.getLogger("chronosflow")


@dataclass(frozen=True)
class ShutdownReport:
    graceful: bool
    in_flight_at_timeout: int
    pending_preserved: int
    elapsed_seconds: float


class _Heartbeat:
    def __init__(
        self,
        *,
        store: SQLiteJobStore,
        job_id: str,
        worker_id: str,
        interval_seconds: float,
        lease_seconds: float,
        clock: Clock,
    ) -> None:
        self.store = store
        self.job_id = job_id
        self.worker_id = worker_id
        self.interval_seconds = interval_seconds
        self.lease_seconds = lease_seconds
        self.clock = clock
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def pulse(self) -> None:
        self.store.heartbeat(
            self.job_id,
            self.worker_id,
            lease_expires_at=self.clock.now() + timedelta(seconds=self.lease_seconds),
        )

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=self.interval_seconds + 0.5)

    def _run(self) -> None:
        while not self._stop.wait(self.interval_seconds):
            try:
                if not self.store.heartbeat(
                    self.job_id,
                    self.worker_id,
                    lease_expires_at=self.clock.now() + timedelta(seconds=self.lease_seconds),
                ):
                    return
            except Exception:  # pragma: no cover - defensive logging path
                logger.exception("heartbeat failed for job %s", self.job_id)


class SchedulerEngine:
    """Durable scheduler and fixed-size worker pool.

    The engine deliberately separates four responsibilities:

    * SQLite is the source of truth for lifecycle state.
    * ``BoundedDelayPriorityQueue`` handles local time/priority ordering.
    * the scheduler thread materializes recurring jobs.
    * worker threads execute registered handlers and apply retry policy.
    """

    def __init__(
        self,
        *,
        store: SQLiteJobStore,
        registry: TaskRegistry,
        workers: int = 4,
        max_pending_jobs: int = 1_000,
        lease_seconds: float = 30.0,
        heartbeat_interval_seconds: float = 5.0,
        scheduler_poll_seconds: float = 0.25,
        clock: Clock | None = None,
        random_source: random.Random | None = None,
    ) -> None:
        if workers < 1:
            raise ValueError("workers must be at least 1")
        if max_pending_jobs < workers:
            raise ValueError("max_pending_jobs must be at least the worker count")
        if heartbeat_interval_seconds >= lease_seconds:
            raise ValueError("heartbeat interval must be shorter than the lease")
        self.store = store
        self.registry = registry
        self.workers = workers
        self.max_pending_jobs = max_pending_jobs
        self.lease_seconds = lease_seconds
        self.heartbeat_interval_seconds = heartbeat_interval_seconds
        self.scheduler_poll_seconds = scheduler_poll_seconds
        self.clock = clock or SystemClock()
        self.random = random_source or random.Random()

        self._queue = BoundedDelayPriorityQueue(max_pending_jobs)
        self._capacity = threading.BoundedSemaphore(max_pending_jobs)
        self._admission_lock = threading.Lock()
        self._admitted_ids: set[str] = set()
        self._accepting = True
        self._started = False
        self._lifecycle_lock = threading.Lock()
        self._scheduler_stop = threading.Event()
        self._stop_dequeue = threading.Event()
        self._cancel_inflight = threading.Event()
        self._threads: list[threading.Thread] = []
        self._scheduler_thread: threading.Thread | None = None
        self._inflight = 0
        self._inflight_condition = threading.Condition()

    def start(self) -> None:
        with self._lifecycle_lock:
            if self._started:
                return
            self.store.recover_expired_leases(now=self.clock.now())
            for job in self.store.dispatchable_jobs():
                if not self._admit_durable_job(job):
                    break
                self._enqueue_existing(job)
            self._scheduler_thread = threading.Thread(
                target=self._scheduler_loop,
                name="chronosflow-scheduler",
                daemon=True,
            )
            self._scheduler_thread.start()
            self._threads = [
                threading.Thread(
                    target=self._worker_loop,
                    args=(f"worker-{index + 1}",),
                    name=f"chronosflow-worker-{index + 1}",
                    daemon=True,
                )
                for index in range(self.workers)
            ]
            for thread in self._threads:
                thread.start()
            self._started = True

    def submit(
        self,
        task_name: str,
        payload: Mapping[str, Any] | None = None,
        *,
        run_at: datetime | None = None,
        delay_seconds: float | None = None,
        priority: int = 0,
        retry_policy: RetryPolicy | None = None,
        idempotency_key: str | None = None,
        correlation_id: str | None = None,
        timeout: float = 0.0,
    ) -> Job:
        if not self._accepting:
            raise EngineShuttingDown("scheduler is not accepting new jobs")
        self.registry.get(task_name)  # fail fast before consuming capacity
        if idempotency_key:
            existing = self.store.find_by_idempotency_key(idempotency_key)
            if existing is not None:
                return existing
        acquired = self._capacity.acquire(timeout=timeout)
        if not acquired:
            raise BackpressureError(
                f"active-job capacity {self.max_pending_jobs} has been reached"
            )
        now = self.clock.now()
        if run_at is not None and delay_seconds is not None:
            self._capacity.release()
            raise ValueError("provide either run_at or delay_seconds, not both")
        scheduled_for = run_at or now + timedelta(seconds=delay_seconds or 0.0)
        if scheduled_for.tzinfo is None:
            scheduled_for = scheduled_for.astimezone(timezone.utc)
        job = Job.create(
            task_name=task_name,
            payload=payload or {},
            now=now,
            run_at=scheduled_for,
            priority=priority,
            retry_policy=retry_policy,
            idempotency_key=idempotency_key,
            correlation_id=correlation_id,
        )
        admitted_id: str | None = None
        try:
            stored = self.store.add_job(job)
            if stored.id != job.id:
                with self._admission_lock:
                    already_admitted = stored.id in self._admitted_ids
                    if not already_admitted:
                        self._admitted_ids.add(stored.id)
                        admitted_id = stored.id
                if already_admitted:
                    self._capacity.release()
                else:
                    self._enqueue_existing(stored)
                return stored
            with self._admission_lock:
                self._admitted_ids.add(job.id)
                admitted_id = job.id
            self._enqueue_existing(job)
            return job
        except Exception:
            if admitted_id is not None:
                with self._admission_lock:
                    self._admitted_ids.discard(admitted_id)
            self._capacity.release()
            raise

    def schedule_cron(
        self,
        task_name: str,
        cron: str,
        payload: Mapping[str, Any] | None = None,
        *,
        priority: int = 0,
        retry_policy: RetryPolicy | None = None,
        idempotency_prefix: str | None = None,
        schedule_id: str | None = None,
    ) -> RecurringSchedule:
        if not self._accepting:
            raise EngineShuttingDown("scheduler is not accepting new schedules")
        self.registry.get(task_name)
        expression = CronExpression(cron)
        schedule = RecurringSchedule(
            id=schedule_id or new_schedule_id(),
            task_name=task_name,
            payload=dict(payload or {}),
            cron=cron,
            priority=priority,
            retry_policy=retry_policy or RetryPolicy(),
            next_run_at=expression.next_after(self.clock.now()),
            active=True,
            idempotency_prefix=idempotency_prefix,
        )
        return self.store.add_schedule(schedule)

    def cancel(self, job_id: str) -> Job:
        job = self.store.cancel(job_id, now=self.clock.now())
        self._queue.remove(job_id)
        self._release_capacity(job_id)
        return job

    def requeue_dead_letter(self, job_id: str) -> Job:
        if not self._accepting:
            raise EngineShuttingDown("scheduler is not accepting requeued jobs")
        if not self._capacity.acquire(timeout=0):
            raise BackpressureError("cannot requeue because active-job capacity is full")
        try:
            job = self.store.requeue_dead_letter(job_id, now=self.clock.now())
            with self._admission_lock:
                self._admitted_ids.add(job.id)
            self._enqueue_existing(job)
            return job
        except Exception:
            with self._admission_lock:
                self._admitted_ids.discard(job_id)
            self._capacity.release()
            raise

    def get(self, job_id: str) -> Job:
        return self.store.get_job(job_id)

    def wait_for(self, job_id: str, *, timeout: float = 10.0, interval: float = 0.01) -> Job:
        deadline = time.monotonic() + timeout
        while True:
            job = self.store.get_job(job_id)
            if job.state.terminal:
                return job
            if time.monotonic() >= deadline:
                raise TimeoutError(f"job {job_id} did not finish within {timeout} seconds")
            time.sleep(interval)

    def shutdown(self, *, timeout: float = 10.0, drain: bool = True) -> ShutdownReport:
        started_at = time.monotonic()
        with self._lifecycle_lock:
            self._accepting = False
            self._scheduler_stop.set()
            self._stop_dequeue.set()
            self._queue.close(discard=True)
        if self._scheduler_thread is not None:
            self._scheduler_thread.join(timeout=min(1.0, timeout))
        graceful = True
        if drain:
            deadline = time.monotonic() + timeout
            with self._inflight_condition:
                while self._inflight > 0:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        graceful = False
                        break
                    self._inflight_condition.wait(remaining)
        else:
            graceful = False
        if not graceful:
            self._cancel_inflight.set()
        for thread in self._threads:
            thread.join(timeout=0.2)
        with self._inflight_condition:
            in_flight = self._inflight
        pending = self.store.state_count(JobState.PENDING, JobState.RETRYING)
        return ShutdownReport(
            graceful=graceful and in_flight == 0,
            in_flight_at_timeout=in_flight,
            pending_preserved=pending,
            elapsed_seconds=time.monotonic() - started_at,
        )

    def _release_capacity(self, job_id: str) -> None:
        with self._admission_lock:
            if job_id not in self._admitted_ids:
                return
            self._admitted_ids.remove(job_id)
        self._capacity.release()

    def _admit_durable_job(self, job: Job) -> bool:
        with self._admission_lock:
            if job.id in self._admitted_ids:
                return True
        if not self._capacity.acquire(timeout=0):
            return False
        with self._admission_lock:
            if job.id in self._admitted_ids:
                self._capacity.release()
                return True
            self._admitted_ids.add(job.id)
        return True

    def _enqueue_existing(self, job: Job) -> None:
        try:
            self._queue.put(job.id, run_at=job.run_at, priority=job.priority, timeout=0)
        except (BackpressureError, RuntimeError):
            logger.warning("local queue unavailable for job %s; it remains durable", job.id)

    def _scheduler_loop(self) -> None:
        while not self._scheduler_stop.wait(self.scheduler_poll_seconds):
            try:
                now = self.clock.now()
                for recovered in self.store.recover_expired_leases(now=now):
                    if recovered.state is JobState.DEAD:
                        self._release_capacity(recovered.id)
                    elif recovered.state is JobState.RETRYING:
                        if self._admit_durable_job(recovered):
                            self._enqueue_existing(recovered)

                while self._capacity.acquire(timeout=0):
                    jobs = self.store.materialize_due_schedules(now=now, limit=1)
                    if not jobs:
                        self._capacity.release()
                        break
                    job = jobs[0]
                    with self._admission_lock:
                        self._admitted_ids.add(job.id)
                    try:
                        self._queue.put(
                            job.id, run_at=job.run_at, priority=job.priority, timeout=0
                        )
                    except (BackpressureError, RuntimeError):
                        # The durable row is preserved; polling can admit it later.
                        self._release_capacity(job.id)
                        break

                # Discover jobs inserted by another producer process while this
                # worker pool is already running.
                for job in self.store.dispatchable_jobs():
                    if not self._admit_durable_job(job):
                        break
                    self._enqueue_existing(job)
            except Exception:  # pragma: no cover - defensive logging path
                logger.exception("scheduler loop failed")

    def _worker_loop(self, worker_id: str) -> None:
        while not self._stop_dequeue.is_set():
            job_id = self._queue.get(timeout=0.2)
            if job_id is None:
                continue
            if self._stop_dequeue.is_set():
                return
            now = self.clock.now()
            job = self.store.claim_job(
                job_id,
                worker_id=worker_id,
                now=now,
                lease_expires_at=now + timedelta(seconds=self.lease_seconds),
            )
            if job is None:
                continue
            with self._inflight_condition:
                self._inflight += 1
            try:
                self._execute(job, worker_id)
            finally:
                with self._inflight_condition:
                    self._inflight -= 1
                    self._inflight_condition.notify_all()

    def _execute(self, job: Job, worker_id: str) -> None:
        heartbeat = _Heartbeat(
            store=self.store,
            job_id=job.id,
            worker_id=worker_id,
            interval_seconds=self.heartbeat_interval_seconds,
            lease_seconds=self.lease_seconds,
            clock=self.clock,
        )
        heartbeat.start()

        def run_once(effect_name: str, operation: Callable[[str], Any]) -> Any:
            base_key = job.idempotency_key or job.id
            effect_key = f"{base_key}:{effect_name}"
            owner = f"{worker_id}:{uuid.uuid4()}"
            now = self.clock.now()
            status, result = self.store.acquire_effect(
                effect_key,
                owner=owner,
                now=now,
                lease_expires_at=now + timedelta(seconds=self.lease_seconds),
            )
            if status == "COMPLETED":
                return result
            if status == "BUSY":
                raise RuntimeError(f"idempotent effect is already in progress: {effect_key}")
            try:
                result = operation(effect_key)
            except Exception:
                self.store.abandon_effect(effect_key, owner=owner)
                raise
            self.store.complete_effect(
                effect_key, owner=owner, result=result, now=self.clock.now()
            )
            return result

        context = JobContext(
            job=job,
            worker_id=worker_id,
            cancel_event=self._cancel_inflight,
            heartbeat=heartbeat.pulse,
            run_once=run_once,
        )
        try:
            handler = self.registry.get(job.task_name)
            result = handler(context, dict(job.payload))
            self.store.transition(
                job.id,
                source=JobState.RUNNING,
                target=JobState.SUCCEEDED,
                now=self.clock.now(),
                result=result,
                clear_lease=True,
            )
            self._release_capacity(job.id)
        except Exception as exc:
            error = "".join(traceback.format_exception_only(type(exc), exc)).strip()
            failed = self.store.transition(
                job.id,
                source=JobState.RUNNING,
                target=JobState.FAILED,
                now=self.clock.now(),
                error=error,
                clear_lease=True,
            )
            if failed.attempt < failed.retry_policy.max_attempts:
                delay = failed.retry_policy.delay_for(failed.attempt, self.random)
                retry_at = self.clock.now() + timedelta(seconds=delay)
                retrying = self.store.transition(
                    job.id,
                    source=JobState.FAILED,
                    target=JobState.RETRYING,
                    now=self.clock.now(),
                    run_at=retry_at,
                    clear_lease=True,
                )
                if not self._stop_dequeue.is_set():
                    try:
                        self._queue.put(
                            retrying.id,
                            run_at=retrying.run_at,
                            priority=retrying.priority,
                            timeout=1.0,
                        )
                    except (BackpressureError, RuntimeError):
                        logger.info(
                            "retry job %s remains durable for the next engine start", retrying.id
                        )
            else:
                self.store.transition(
                    job.id,
                    source=JobState.FAILED,
                    target=JobState.DEAD,
                    now=self.clock.now(),
                    clear_lease=True,
                )
                self._release_capacity(job.id)
        finally:
            heartbeat.stop()
