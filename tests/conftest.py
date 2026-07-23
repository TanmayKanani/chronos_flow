from __future__ import annotations

from pathlib import Path

import pytest

from chronosflow import SQLiteJobStore, TaskRegistry


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "chronosflow-test.db"


@pytest.fixture
def store(db_path: Path) -> SQLiteJobStore:
    return SQLiteJobStore(db_path)


@pytest.fixture
def registry() -> TaskRegistry:
    return TaskRegistry()
