# HTTP API

Install the optional dependencies:

```bash
pip install -e ".[api]"
```

Run the built-in control plane:

```bash
chronosflow --database jobs.db serve --workers 4
```

## Submit

```http
POST /jobs
Content-Type: application/json
```

```json
{
  "task_name": "system.echo",
  "payload": {"message": "hello"},
  "delay_seconds": 0,
  "priority": 10,
  "retry": {
    "max_attempts": 3,
    "base_delay_seconds": 1,
    "max_delay_seconds": 60,
    "jitter": true
  },
  "idempotency_key": "request-1001"
}
```

## Operational endpoints

| Method | Path | Purpose |
|---|---|---|
| GET | `/health` | Readiness and active-job count |
| GET | `/tasks` | Registered task names |
| POST | `/jobs` | Submit immediate or delayed work |
| GET | `/jobs` | Filter/list jobs |
| GET | `/jobs/{id}` | Inspect state and result |
| POST | `/jobs/{id}/cancel` | Cancel pending/retrying work |
| POST | `/schedules` | Create a recurring schedule |
| GET | `/schedules` | List schedules |
| GET | `/dead-letters` | Inspect exhausted jobs |
| POST | `/dead-letters/{id}/requeue` | Retry after operator intervention |

The HTTP server is a control plane. Task handlers must be registered in the application process that creates the engine.
