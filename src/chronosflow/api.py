from datetime import datetime
from typing import Any

from .engine import SchedulerEngine
from .enums import JobState
from .exceptions import BackpressureError, ChronosFlowError, JobNotFound
from .models import Job, RetryPolicy


def _job_to_dict(job: Job) -> dict[str, Any]:
    return {
        "id": job.id,
        "task_name": job.task_name,
        "payload": dict(job.payload),
        "state": job.state.value,
        "priority": job.priority,
        "run_at": job.run_at,
        "created_at": job.created_at,
        "updated_at": job.updated_at,
        "attempt": job.attempt,
        "max_attempts": job.retry_policy.max_attempts,
        "idempotency_key": job.idempotency_key,
        "correlation_id": job.correlation_id,
        "result": job.result,
        "error": job.error,
        "worker_id": job.worker_id,
        "lease_expires_at": job.lease_expires_at,
    }


def create_app(engine: SchedulerEngine):
    """Create an optional FastAPI control-plane application.

    Install with ``pip install chronosflow-engine[api]``.
    """
    try:
        from contextlib import asynccontextmanager

        from fastapi import FastAPI, HTTPException, Query
        from pydantic import BaseModel, Field
    except ImportError as exc:  # pragma: no cover - depends on optional install
        raise RuntimeError("install chronosflow-engine[api] to use the HTTP API") from exc

    class RetryPolicyInput(BaseModel):
        max_attempts: int = Field(default=3, ge=1, le=100)
        base_delay_seconds: float = Field(default=1.0, ge=0)
        max_delay_seconds: float = Field(default=60.0, ge=0)
        jitter: bool = True

        def to_domain(self) -> RetryPolicy:
            return RetryPolicy(**self.model_dump())

    class SubmitJobInput(BaseModel):
        task_name: str
        payload: dict[str, Any] = Field(default_factory=dict)
        run_at: datetime | None = None
        delay_seconds: float | None = Field(default=None, ge=0)
        priority: int = Field(default=0, ge=-100, le=100)
        retry: RetryPolicyInput = Field(default_factory=RetryPolicyInput)
        idempotency_key: str | None = None
        correlation_id: str | None = None
        admission_timeout_seconds: float = Field(default=0.0, ge=0, le=30)

    class CronScheduleInput(BaseModel):
        task_name: str
        cron: str
        payload: dict[str, Any] = Field(default_factory=dict)
        priority: int = Field(default=0, ge=-100, le=100)
        retry: RetryPolicyInput = Field(default_factory=RetryPolicyInput)
        idempotency_prefix: str | None = None

    @asynccontextmanager
    async def lifespan(app):
        engine.start()
        try:
            yield
        finally:
            engine.shutdown(timeout=10, drain=True)

    app = FastAPI(
        title="ChronosFlow Control Plane",
        version="0.1.0",
        description="Submit, inspect, cancel, schedule, and requeue durable jobs.",
        lifespan=lifespan,
    )

    @app.exception_handler(ChronosFlowError)
    async def handle_domain_error(request, exc: ChronosFlowError):
        status = 404 if isinstance(exc, JobNotFound) else 409
        if isinstance(exc, BackpressureError):
            status = 429
        return __import__("fastapi").responses.JSONResponse(
            status_code=status, content={"detail": str(exc)}
        )

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "registered_tasks": engine.registry.names(),
            "active_jobs": engine.store.active_count(),
        }

    @app.get("/tasks")
    def tasks() -> dict[str, Any]:
        return {"tasks": engine.registry.names()}

    @app.post("/jobs", status_code=202)
    def submit_job(body: SubmitJobInput) -> dict[str, Any]:
        try:
            job = engine.submit(
                body.task_name,
                body.payload,
                run_at=body.run_at,
                delay_seconds=body.delay_seconds,
                priority=body.priority,
                retry_policy=body.retry.to_domain(),
                idempotency_key=body.idempotency_key,
                correlation_id=body.correlation_id,
                timeout=body.admission_timeout_seconds,
            )
            return _job_to_dict(job)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    @app.get("/jobs")
    def list_jobs(
        state: list[JobState] | None = Query(default=None), limit: int = Query(100, ge=1, le=1000)
    ) -> list[dict[str, Any]]:
        return [_job_to_dict(job) for job in engine.store.list_jobs(states=state, limit=limit)]

    @app.get("/jobs/{job_id}")
    def get_job(job_id: str) -> dict[str, Any]:
        return _job_to_dict(engine.get(job_id))

    @app.post("/jobs/{job_id}/cancel")
    def cancel_job(job_id: str) -> dict[str, Any]:
        return _job_to_dict(engine.cancel(job_id))

    @app.get("/dead-letters")
    def dead_letters(limit: int = Query(100, ge=1, le=1000)) -> list[dict[str, Any]]:
        return [
            {
                "job_id": item.job_id,
                "task_name": item.task_name,
                "payload": dict(item.payload),
                "attempts": item.attempts,
                "last_error": item.last_error,
                "dead_at": item.dead_at,
            }
            for item in engine.store.list_dead_letters(limit=limit)
        ]

    @app.post("/dead-letters/{job_id}/requeue")
    def requeue(job_id: str) -> dict[str, Any]:
        return _job_to_dict(engine.requeue_dead_letter(job_id))

    @app.post("/schedules", status_code=201)
    def create_schedule(body: CronScheduleInput) -> dict[str, Any]:
        schedule = engine.schedule_cron(
            body.task_name,
            body.cron,
            body.payload,
            priority=body.priority,
            retry_policy=body.retry.to_domain(),
            idempotency_prefix=body.idempotency_prefix,
        )
        return {
            "id": schedule.id,
            "task_name": schedule.task_name,
            "cron": schedule.cron,
            "next_run_at": schedule.next_run_at,
            "active": schedule.active,
        }

    @app.get("/schedules")
    def list_schedules() -> list[dict[str, Any]]:
        return [
            {
                "id": item.id,
                "task_name": item.task_name,
                "payload": dict(item.payload),
                "cron": item.cron,
                "priority": item.priority,
                "next_run_at": item.next_run_at,
                "active": item.active,
                "idempotency_prefix": item.idempotency_prefix,
            }
            for item in engine.store.list_schedules()
        ]

    return app
