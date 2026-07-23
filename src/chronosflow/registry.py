from __future__ import annotations

from collections.abc import Callable
from typing import Any, TypeAlias

from .exceptions import TaskNotRegistered
from .models import JobContext

TaskHandler: TypeAlias = Callable[[JobContext, dict[str, Any]], Any]


class TaskRegistry:
    def __init__(self) -> None:
        self._tasks: dict[str, TaskHandler] = {}

    def register(self, name: str, handler: TaskHandler | None = None):
        if not name or not name.strip():
            raise ValueError("task name cannot be empty")

        def decorator(function: TaskHandler) -> TaskHandler:
            if name in self._tasks:
                raise ValueError(f"task already registered: {name}")
            self._tasks[name] = function
            return function

        if handler is not None:
            return decorator(handler)
        return decorator

    def get(self, name: str) -> TaskHandler:
        try:
            return self._tasks[name]
        except KeyError as exc:
            raise TaskNotRegistered(name) from exc

    def names(self) -> tuple[str, ...]:
        return tuple(sorted(self._tasks))
