from __future__ import annotations

import json
import time

import pytest

from chronosflow import SchedulerEngine, SQLiteJobStore, TaskRegistry
from chronosflow.api import create_app
from chronosflow.cli import main


def test_fastapi_submit_and_read_flow(tmp_path) -> None:
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    registry = TaskRegistry()

    @registry.register("add")
    def add(context, payload):
        return payload["a"] + payload["b"]

    engine = SchedulerEngine(
        store=SQLiteJobStore(tmp_path / "api.db"),
        registry=registry,
        workers=1,
        max_pending_jobs=10,
        lease_seconds=2,
        heartbeat_interval_seconds=0.1,
    )
    with TestClient(create_app(engine)) as client:
        assert client.get("/health").status_code == 200
        response = client.post(
            "/jobs",
            json={"task_name": "add", "payload": {"a": 2, "b": 5}},
        )
        assert response.status_code == 202
        job_id = response.json()["id"]
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            job = client.get(f"/jobs/{job_id}").json()
            if job["state"] == "SUCCEEDED":
                break
            time.sleep(0.01)
        assert job["result"] == 7
        assert client.get("/jobs", params={"state": "SUCCEEDED"}).status_code == 200


def test_cli_can_submit_and_show_durable_job(tmp_path, capsys) -> None:
    database = str(tmp_path / "cli.db")
    assert main(
        [
            "--database",
            database,
            "submit",
            "system.echo",
            "--payload",
            '{"hello":"world"}',
        ]
    ) == 0
    submitted = json.loads(capsys.readouterr().out)
    assert submitted["state"] == "PENDING"
    assert main(["--database", database, "show", submitted["id"]]) == 0
    shown = json.loads(capsys.readouterr().out)
    assert shown["id"] == submitted["id"]
