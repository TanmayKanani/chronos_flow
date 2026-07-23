from __future__ import annotations

import time
from typing import Any

from .models import JobContext
from .registry import TaskRegistry


def register_builtin_tasks(registry: TaskRegistry) -> None:
    """Register small safe tasks used by the CLI and examples."""

    @registry.register("system.echo")
    def echo(context: JobContext, payload: dict[str, Any]) -> dict[str, Any]:
        return payload

    @registry.register("system.sleep")
    def sleep_task(context: JobContext, payload: dict[str, Any]) -> dict[str, Any]:
        seconds = float(payload.get("seconds", 1.0))
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            context.raise_if_cancelled()
            time.sleep(min(0.05, max(0.0, deadline - time.monotonic())))
        return {"slept_seconds": seconds}

    @registry.register("system.fail")
    def fail(context: JobContext, payload: dict[str, Any]) -> None:
        raise RuntimeError(str(payload.get("message", "requested failure")))
