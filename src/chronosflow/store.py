from __future__ import annotations

import json
import sqlite3
import threading
import uuid
from contextlib import closing
from collections.abc import Iterable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .cron import CronExpression
from .enums import JobState
from .exceptions import InvalidStateTransition, JobNotFound
from .models import DeadLetter, Job, RecurringSchedule, RetryPolicy
from .state_machine import assert_transition


def _iso(value: datetime | None) -> str | None:
    return None if value is None else value.astimezone(timezone.utc).isoformat()


def _dt(value: str | None) -> datetime | None:
    return None if value is None else datetime.fromisoformat(value).astimezone(timezone.utc)


def _json(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


class SQLiteJobStore:
    """Durable SQLite store with atomic state transitions.

    Each operation opens its own connection. SQLite WAL mode permits concurrent
    readers and serializes writers, which is sufficient for a single-host worker
    pool and makes the persistence behavior easy to inspect in interviews.
    """

    def __init__(self, path: str | Path = "chronosflow.db") -> None:
        self.path = str(path)
        self._schema_lock = threading.Lock()
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=30000")
        return connection

    def _initialize(self) -> None:
        with self._schema_lock, closing(self._connect()) as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY,
                    task_name TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    state TEXT NOT NULL,
                    priority INTEGER NOT NULL,
                    run_at TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    attempt INTEGER NOT NULL,
                    max_attempts INTEGER NOT NULL,
                    base_delay_seconds REAL NOT NULL,
                    max_delay_seconds REAL NOT NULL,
                    jitter INTEGER NOT NULL,
                    idempotency_key TEXT UNIQUE,
                    correlation_id TEXT,
                    result_json TEXT,
                    error TEXT,
                    worker_id TEXT,
                    lease_expires_at TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_jobs_dispatch
                    ON jobs(state, run_at, priority DESC);
                CREATE INDEX IF NOT EXISTS idx_jobs_lease
                    ON jobs(state, lease_expires_at);

                CREATE TABLE IF NOT EXISTS dead_letters (
                    job_id TEXT PRIMARY KEY,
                    task_name TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    attempts INTEGER NOT NULL,
                    last_error TEXT NOT NULL,
                    dead_at TEXT NOT NULL,
                    FOREIGN KEY(job_id) REFERENCES jobs(id)
                );

                CREATE TABLE IF NOT EXISTS schedules (
                    id TEXT PRIMARY KEY,
                    task_name TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    cron TEXT NOT NULL,
                    priority INTEGER NOT NULL,
                    max_attempts INTEGER NOT NULL,
                    base_delay_seconds REAL NOT NULL,
                    max_delay_seconds REAL NOT NULL,
                    jitter INTEGER NOT NULL,
                    next_run_at TEXT NOT NULL,
                    active INTEGER NOT NULL,
                    idempotency_prefix TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_schedules_due
                    ON schedules(active, next_run_at);

                CREATE TABLE IF NOT EXISTS effects (
                    effect_key TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    owner TEXT,
                    lease_expires_at TEXT,
                    result_json TEXT,
                    updated_at TEXT NOT NULL
                );
                """
            )

    def add_job(self, job: Job) -> Job:
        with closing(self._connect()) as connection:
            try:
                connection.execute("BEGIN IMMEDIATE")
                connection.execute(
                    """
                    INSERT INTO jobs (
                        id, task_name, payload_json, state, priority, run_at,
                        created_at, updated_at, attempt, max_attempts,
                        base_delay_seconds, max_delay_seconds, jitter,
                        idempotency_key, correlation_id, result_json, error,
                        worker_id, lease_expires_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    self._job_values(job),
                )
                connection.commit()
                return job
            except sqlite3.IntegrityError:
                connection.rollback()
                if job.idempotency_key:
                    existing = self.find_by_idempotency_key(job.idempotency_key)
                    if existing is not None:
                        return existing
                raise

    def _job_values(self, job: Job) -> tuple[Any, ...]:
        return (
            job.id,
            job.task_name,
            _json(job.payload),
            job.state.value,
            job.priority,
            _iso(job.run_at),
            _iso(job.created_at),
            _iso(job.updated_at),
            job.attempt,
            job.retry_policy.max_attempts,
            job.retry_policy.base_delay_seconds,
            job.retry_policy.max_delay_seconds,
            int(job.retry_policy.jitter),
            job.idempotency_key,
            job.correlation_id,
            None if job.result is None else _json(job.result),
            job.error,
            job.worker_id,
            _iso(job.lease_expires_at),
        )

    def get_job(self, job_id: str) -> Job:
        with closing(self._connect()) as connection:
            row = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        if row is None:
            raise JobNotFound(job_id)
        return self._row_to_job(row)

    def find_by_idempotency_key(self, key: str) -> Job | None:
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT * FROM jobs WHERE idempotency_key = ?", (key,)
            ).fetchone()
        return None if row is None else self._row_to_job(row)

    def list_jobs(
        self,
        *,
        states: Iterable[JobState] | None = None,
        limit: int = 100,
    ) -> list[Job]:
        query = "SELECT * FROM jobs"
        parameters: list[Any] = []
        state_values = [state.value for state in states or []]
        if state_values:
            placeholders = ",".join("?" for _ in state_values)
            query += f" WHERE state IN ({placeholders})"
            parameters.extend(state_values)
        query += " ORDER BY created_at DESC LIMIT ?"
        parameters.append(limit)
        with closing(self._connect()) as connection:
            rows = connection.execute(query, parameters).fetchall()
        return [self._row_to_job(row) for row in rows]

    def dispatchable_jobs(self, *, limit: int = 10_000) -> list[Job]:
        with closing(self._connect()) as connection:
            rows = connection.execute(
                """
                SELECT * FROM jobs
                WHERE state IN (?, ?)
                ORDER BY run_at ASC, priority DESC, created_at ASC
                LIMIT ?
                """,
                (JobState.PENDING.value, JobState.RETRYING.value, limit),
            ).fetchall()
        return [self._row_to_job(row) for row in rows]

    def state_count(self, *states: JobState) -> int:
        if not states:
            return 0
        placeholders = ",".join("?" for _ in states)
        with closing(self._connect()) as connection:
            row = connection.execute(
                f"SELECT COUNT(*) AS count FROM jobs WHERE state IN ({placeholders})",
                [state.value for state in states],
            ).fetchone()
        return int(row["count"])

    def active_jobs(self, *, limit: int = 10_000) -> list[Job]:
        return self.list_jobs(
            states=[
                JobState.PENDING,
                JobState.RETRYING,
                JobState.RUNNING,
                JobState.FAILED,
            ],
            limit=limit,
        )

    def active_count(self) -> int:
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT COUNT(*) AS count FROM jobs WHERE state IN (?, ?, ?, ?)",
                (
                    JobState.PENDING.value,
                    JobState.RETRYING.value,
                    JobState.RUNNING.value,
                    JobState.FAILED.value,
                ),
            ).fetchone()
        return int(row["count"])

    def claim_job(
        self,
        job_id: str,
        *,
        worker_id: str,
        now: datetime,
        lease_expires_at: datetime,
    ) -> Job | None:
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            cursor = connection.execute(
                """
                UPDATE jobs
                SET state = ?, worker_id = ?, lease_expires_at = ?,
                    attempt = attempt + 1, updated_at = ?
                WHERE id = ? AND state IN (?, ?) AND run_at <= ?
                """,
                (
                    JobState.RUNNING.value,
                    worker_id,
                    _iso(lease_expires_at),
                    _iso(now),
                    job_id,
                    JobState.PENDING.value,
                    JobState.RETRYING.value,
                    _iso(now),
                ),
            )
            if cursor.rowcount != 1:
                connection.rollback()
                return None
            row = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            connection.commit()
        return self._row_to_job(row)

    def transition(
        self,
        job_id: str,
        *,
        source: JobState,
        target: JobState,
        now: datetime,
        result: Any = None,
        error: str | None = None,
        run_at: datetime | None = None,
        clear_lease: bool = False,
    ) -> Job:
        assert_transition(source, target)
        assignments = ["state = ?", "updated_at = ?"]
        values: list[Any] = [target.value, _iso(now)]
        if result is not None:
            assignments.append("result_json = ?")
            values.append(_json(result))
        if error is not None:
            assignments.append("error = ?")
            values.append(error)
        if run_at is not None:
            assignments.append("run_at = ?")
            values.append(_iso(run_at))
        if clear_lease:
            assignments.extend(["worker_id = NULL", "lease_expires_at = NULL"])
        values.extend([job_id, source.value])
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            cursor = connection.execute(
                f"UPDATE jobs SET {', '.join(assignments)} WHERE id = ? AND state = ?",
                values,
            )
            if cursor.rowcount != 1:
                connection.rollback()
                current = self.get_job(job_id)
                raise InvalidStateTransition(
                    f"expected {source.value}, found {current.state.value}; target={target.value}"
                )
            if target is JobState.DEAD:
                row = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
                connection.execute(
                    """
                    INSERT OR REPLACE INTO dead_letters
                    (job_id, task_name, payload_json, attempts, last_error, dead_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        job_id,
                        row["task_name"],
                        row["payload_json"],
                        row["attempt"],
                        row["error"] or "unknown error",
                        _iso(now),
                    ),
                )
            row = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            connection.commit()
        return self._row_to_job(row)

    def heartbeat(self, job_id: str, worker_id: str, *, lease_expires_at: datetime) -> bool:
        with closing(self._connect()) as connection:
            cursor = connection.execute(
                """
                UPDATE jobs SET lease_expires_at = ?, updated_at = ?
                WHERE id = ? AND state = ? AND worker_id = ?
                """,
                (
                    _iso(lease_expires_at),
                    _iso(datetime.now(timezone.utc)),
                    job_id,
                    JobState.RUNNING.value,
                    worker_id,
                ),
            )
        return cursor.rowcount == 1

    def cancel(self, job_id: str, *, now: datetime) -> Job:
        job = self.get_job(job_id)
        if job.state not in {JobState.PENDING, JobState.RETRYING}:
            raise InvalidStateTransition(f"cannot cancel job in state {job.state.value}")
        return self.transition(
            job_id,
            source=job.state,
            target=JobState.CANCELLED,
            now=now,
            clear_lease=True,
        )

    def recover_expired_leases(self, *, now: datetime) -> list[Job]:
        recovered: list[Job] = []
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            rows = connection.execute(
                """
                SELECT * FROM jobs
                WHERE state = ? AND lease_expires_at IS NOT NULL AND lease_expires_at < ?
                """,
                (JobState.RUNNING.value, _iso(now)),
            ).fetchall()
            for row in rows:
                job = self._row_to_job(row)
                error = "worker lease expired before completion"
                if job.attempt < job.retry_policy.max_attempts:
                    target = JobState.RETRYING
                    run_at = now
                else:
                    target = JobState.DEAD
                    run_at = job.run_at
                connection.execute(
                    """
                    UPDATE jobs
                    SET state = ?, error = ?, run_at = ?, updated_at = ?,
                        worker_id = NULL, lease_expires_at = NULL
                    WHERE id = ? AND state = ?
                    """,
                    (
                        target.value,
                        error,
                        _iso(run_at),
                        _iso(now),
                        job.id,
                        JobState.RUNNING.value,
                    ),
                )
                if target is JobState.DEAD:
                    connection.execute(
                        """
                        INSERT OR REPLACE INTO dead_letters
                        (job_id, task_name, payload_json, attempts, last_error, dead_at)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (
                            job.id,
                            job.task_name,
                            _json(job.payload),
                            job.attempt,
                            error,
                            _iso(now),
                        ),
                    )
                updated = connection.execute(
                    "SELECT * FROM jobs WHERE id = ?", (job.id,)
                ).fetchone()
                recovered.append(self._row_to_job(updated))
            connection.commit()
        return recovered

    def list_dead_letters(self, *, limit: int = 100) -> list[DeadLetter]:
        with closing(self._connect()) as connection:
            rows = connection.execute(
                "SELECT * FROM dead_letters ORDER BY dead_at DESC LIMIT ?", (limit,)
            ).fetchall()
        return [
            DeadLetter(
                job_id=row["job_id"],
                task_name=row["task_name"],
                payload=json.loads(row["payload_json"]),
                attempts=row["attempts"],
                last_error=row["last_error"],
                dead_at=_dt(row["dead_at"]),
            )
            for row in rows
        ]

    def requeue_dead_letter(self, job_id: str, *, now: datetime) -> Job:
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if row is None:
                connection.rollback()
                raise JobNotFound(job_id)
            job = self._row_to_job(row)
            if job.state is not JobState.DEAD:
                connection.rollback()
                raise InvalidStateTransition("only DEAD jobs can be requeued")
            connection.execute(
                """
                UPDATE jobs
                SET state = ?, attempt = 0, run_at = ?, updated_at = ?,
                    error = NULL, worker_id = NULL, lease_expires_at = NULL
                WHERE id = ?
                """,
                (JobState.RETRYING.value, _iso(now), _iso(now), job_id),
            )
            connection.execute("DELETE FROM dead_letters WHERE job_id = ?", (job_id,))
            updated = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            connection.commit()
        return self._row_to_job(updated)

    def add_schedule(self, schedule: RecurringSchedule) -> RecurringSchedule:
        with closing(self._connect()) as connection:
            connection.execute(
                """
                INSERT INTO schedules (
                    id, task_name, payload_json, cron, priority, max_attempts,
                    base_delay_seconds, max_delay_seconds, jitter, next_run_at,
                    active, idempotency_prefix
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    schedule.id,
                    schedule.task_name,
                    _json(schedule.payload),
                    schedule.cron,
                    schedule.priority,
                    schedule.retry_policy.max_attempts,
                    schedule.retry_policy.base_delay_seconds,
                    schedule.retry_policy.max_delay_seconds,
                    int(schedule.retry_policy.jitter),
                    _iso(schedule.next_run_at),
                    int(schedule.active),
                    schedule.idempotency_prefix,
                ),
            )
        return schedule

    def materialize_due_schedules(self, *, now: datetime, limit: int | None = None) -> list[Job]:
        created: list[Job] = []
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            query = (
                "SELECT * FROM schedules "
                "WHERE active = 1 AND next_run_at <= ? ORDER BY next_run_at"
            )
            parameters: list[Any] = [_iso(now)]
            if limit is not None:
                query += " LIMIT ?"
                parameters.append(limit)
            rows = connection.execute(query, parameters).fetchall()
            for row in rows:
                scheduled_for = _dt(row["next_run_at"])
                policy = RetryPolicy(
                    max_attempts=row["max_attempts"],
                    base_delay_seconds=row["base_delay_seconds"],
                    max_delay_seconds=row["max_delay_seconds"],
                    jitter=bool(row["jitter"]),
                )
                idempotency_key = None
                if row["idempotency_prefix"]:
                    idempotency_key = f"{row['idempotency_prefix']}:{scheduled_for.isoformat()}"
                job = Job.create(
                    task_name=row["task_name"],
                    payload=json.loads(row["payload_json"]),
                    now=now,
                    run_at=scheduled_for,
                    priority=row["priority"],
                    retry_policy=policy,
                    idempotency_key=idempotency_key,
                    correlation_id=row["id"],
                )
                try:
                    connection.execute(
                        """
                        INSERT INTO jobs (
                            id, task_name, payload_json, state, priority, run_at,
                            created_at, updated_at, attempt, max_attempts,
                            base_delay_seconds, max_delay_seconds, jitter,
                            idempotency_key, correlation_id, result_json, error,
                            worker_id, lease_expires_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        self._job_values(job),
                    )
                    created.append(job)
                except sqlite3.IntegrityError:
                    pass
                next_run = CronExpression(row["cron"]).next_after(scheduled_for)
                connection.execute(
                    "UPDATE schedules SET next_run_at = ? WHERE id = ?",
                    (_iso(next_run), row["id"]),
                )
            connection.commit()
        return created

    def list_schedules(self) -> list[RecurringSchedule]:
        with closing(self._connect()) as connection:
            rows = connection.execute("SELECT * FROM schedules ORDER BY id").fetchall()
        return [
            RecurringSchedule(
                id=row["id"],
                task_name=row["task_name"],
                payload=json.loads(row["payload_json"]),
                cron=row["cron"],
                priority=row["priority"],
                retry_policy=RetryPolicy(
                    max_attempts=row["max_attempts"],
                    base_delay_seconds=row["base_delay_seconds"],
                    max_delay_seconds=row["max_delay_seconds"],
                    jitter=bool(row["jitter"]),
                ),
                next_run_at=_dt(row["next_run_at"]),
                active=bool(row["active"]),
                idempotency_prefix=row["idempotency_prefix"],
            )
            for row in rows
        ]

    def acquire_effect(
        self,
        effect_key: str,
        *,
        owner: str,
        now: datetime,
        lease_expires_at: datetime,
    ) -> tuple[str, Any]:
        """Return (ACQUIRED|COMPLETED|BUSY, result)."""
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM effects WHERE effect_key = ?", (effect_key,)
            ).fetchone()
            if row is None:
                connection.execute(
                    """
                    INSERT INTO effects
                    (effect_key, status, owner, lease_expires_at, result_json, updated_at)
                    VALUES (?, 'IN_PROGRESS', ?, ?, NULL, ?)
                    """,
                    (effect_key, owner, _iso(lease_expires_at), _iso(now)),
                )
                connection.commit()
                return "ACQUIRED", None
            if row["status"] == "COMPLETED":
                connection.commit()
                return "COMPLETED", json.loads(row["result_json"])
            expires = _dt(row["lease_expires_at"])
            if expires is not None and expires <= now:
                connection.execute(
                    """
                    UPDATE effects SET owner = ?, lease_expires_at = ?, updated_at = ?
                    WHERE effect_key = ?
                    """,
                    (owner, _iso(lease_expires_at), _iso(now), effect_key),
                )
                connection.commit()
                return "ACQUIRED", None
            connection.commit()
            return "BUSY", None

    def abandon_effect(self, effect_key: str, *, owner: str) -> bool:
        """Release an in-progress effect after the operation raises.

        The retry will use the same stable downstream idempotency key. Deleting
        the local lease prevents a fast retry from being blocked until expiry.
        """
        with closing(self._connect()) as connection:
            cursor = connection.execute(
                """
                DELETE FROM effects
                WHERE effect_key = ? AND status = 'IN_PROGRESS' AND owner = ?
                """,
                (effect_key, owner),
            )
        return cursor.rowcount == 1

    def complete_effect(self, effect_key: str, *, owner: str, result: Any, now: datetime) -> None:
        with closing(self._connect()) as connection:
            cursor = connection.execute(
                """
                UPDATE effects
                SET status = 'COMPLETED', result_json = ?, updated_at = ?,
                    lease_expires_at = NULL
                WHERE effect_key = ? AND status = 'IN_PROGRESS' AND owner = ?
                """,
                (_json(result), _iso(now), effect_key, owner),
            )
        if cursor.rowcount != 1:
            raise RuntimeError("effect lease was lost before completion")

    def _row_to_job(self, row: sqlite3.Row) -> Job:
        return Job(
            id=row["id"],
            task_name=row["task_name"],
            payload=json.loads(row["payload_json"]),
            state=JobState(row["state"]),
            priority=row["priority"],
            run_at=_dt(row["run_at"]),
            created_at=_dt(row["created_at"]),
            updated_at=_dt(row["updated_at"]),
            attempt=row["attempt"],
            retry_policy=RetryPolicy(
                max_attempts=row["max_attempts"],
                base_delay_seconds=row["base_delay_seconds"],
                max_delay_seconds=row["max_delay_seconds"],
                jitter=bool(row["jitter"]),
            ),
            idempotency_key=row["idempotency_key"],
            correlation_id=row["correlation_id"],
            result=None if row["result_json"] is None else json.loads(row["result_json"]),
            error=row["error"],
            worker_id=row["worker_id"],
            lease_expires_at=_dt(row["lease_expires_at"]),
        )


def new_schedule_id() -> str:
    return str(uuid.uuid4())
