from __future__ import annotations

import argparse
import json
import signal
import sys
import threading
from typing import Any

from .api import create_app
from .builtin_tasks import register_builtin_tasks
from .engine import SchedulerEngine
from .enums import JobState
from .models import RetryPolicy
from .registry import TaskRegistry
from .store import SQLiteJobStore


def _json_value(text: str) -> dict[str, Any]:
    value = json.loads(text)
    if not isinstance(value, dict):
        raise argparse.ArgumentTypeError("payload must decode to a JSON object")
    return value


def _build_runtime(args: argparse.Namespace) -> tuple[SchedulerEngine, TaskRegistry]:
    registry = TaskRegistry()
    register_builtin_tasks(registry)
    store = SQLiteJobStore(args.database)
    engine = SchedulerEngine(
        store=store,
        registry=registry,
        workers=getattr(args, "workers", 4),
        max_pending_jobs=getattr(args, "capacity", 1000),
    )
    return engine, registry


def _print_job(job) -> None:
    print(
        json.dumps(
            {
                "id": job.id,
                "task_name": job.task_name,
                "state": job.state.value,
                "attempt": job.attempt,
                "run_at": job.run_at.isoformat(),
                "priority": job.priority,
                "result": job.result,
                "error": job.error,
            },
            indent=2,
            default=str,
        )
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="chronosflow")
    parser.add_argument("--database", default="chronosflow.db")
    subparsers = parser.add_subparsers(dest="command", required=True)

    worker = subparsers.add_parser("worker", help="run a worker pool")
    worker.add_argument("--workers", type=int, default=4)
    worker.add_argument("--capacity", type=int, default=1000)
    worker.add_argument("--shutdown-timeout", type=float, default=15)

    submit = subparsers.add_parser("submit", help="submit a built-in task")
    submit.add_argument("task_name")
    submit.add_argument("--payload", type=_json_value, default={})
    submit.add_argument("--delay", type=float, default=0)
    submit.add_argument("--priority", type=int, default=0)
    submit.add_argument("--idempotency-key")
    submit.add_argument("--max-attempts", type=int, default=3)

    show = subparsers.add_parser("show", help="show one job")
    show.add_argument("job_id")

    listing = subparsers.add_parser("list", help="list jobs")
    listing.add_argument("--state", action="append", choices=[state.value for state in JobState])
    listing.add_argument("--limit", type=int, default=50)

    dlq = subparsers.add_parser("dlq", help="list dead-lettered jobs")
    dlq.add_argument("--limit", type=int, default=50)

    requeue = subparsers.add_parser("requeue", help="requeue a dead-lettered job")
    requeue.add_argument("job_id")

    schedule = subparsers.add_parser("schedule", help="create a cron schedule")
    schedule.add_argument("task_name")
    schedule.add_argument("cron")
    schedule.add_argument("--payload", type=_json_value, default={})
    schedule.add_argument("--priority", type=int, default=0)
    schedule.add_argument("--idempotency-prefix")

    serve = subparsers.add_parser("serve", help="run the optional FastAPI control plane")
    serve.add_argument("--workers", type=int, default=4)
    serve.add_argument("--capacity", type=int, default=1000)
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8000)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    engine, registry = _build_runtime(args)

    if args.command == "worker":
        engine.start()
        stop = threading.Event()

        def request_stop(signum, frame) -> None:
            stop.set()

        signal.signal(signal.SIGINT, request_stop)
        signal.signal(signal.SIGTERM, request_stop)
        print(f"ChronosFlow running with {args.workers} workers. Press Ctrl+C to stop.")
        stop.wait()
        report = engine.shutdown(timeout=args.shutdown_timeout, drain=True)
        print(json.dumps(report.__dict__, indent=2))
        return 0 if report.graceful else 2

    if args.command == "submit":
        job = engine.submit(
            args.task_name,
            args.payload,
            delay_seconds=args.delay,
            priority=args.priority,
            idempotency_key=args.idempotency_key,
            retry_policy=RetryPolicy(max_attempts=args.max_attempts),
        )
        _print_job(job)
        return 0

    if args.command == "show":
        _print_job(engine.get(args.job_id))
        return 0

    if args.command == "list":
        states = None if not args.state else [JobState(value) for value in args.state]
        for job in engine.store.list_jobs(states=states, limit=args.limit):
            _print_job(job)
        return 0

    if args.command == "dlq":
        for item in engine.store.list_dead_letters(limit=args.limit):
            print(json.dumps(item.__dict__, indent=2, default=str))
        return 0

    if args.command == "requeue":
        _print_job(engine.requeue_dead_letter(args.job_id))
        return 0

    if args.command == "schedule":
        schedule = engine.schedule_cron(
            args.task_name,
            args.cron,
            args.payload,
            priority=args.priority,
            idempotency_prefix=args.idempotency_prefix,
        )
        print(json.dumps(schedule.__dict__, indent=2, default=str))
        return 0

    if args.command == "serve":
        try:
            import uvicorn
        except ImportError:
            parser.error("install chronosflow-engine[api] to use serve")
        uvicorn.run(create_app(engine), host=args.host, port=args.port)
        return 0

    parser.error("unknown command")
    return 2


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
