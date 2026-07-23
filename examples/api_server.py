from chronosflow import SchedulerEngine, SQLiteJobStore, TaskRegistry
from chronosflow.api import create_app

registry = TaskRegistry()


@registry.register("notifications.send")
def send_notification(context, payload):
    return {"sent_to": payload["recipient"]}


engine = SchedulerEngine(
    store=SQLiteJobStore("api-demo.db"),
    registry=registry,
    workers=4,
    max_pending_jobs=1_000,
)
app = create_app(engine)

# Run:
# uvicorn examples.api_server:app --reload
