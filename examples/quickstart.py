from chronosflow import RetryPolicy, SchedulerEngine, SQLiteJobStore, TaskRegistry

registry = TaskRegistry()


@registry.register("math.multiply")
def multiply(context, payload):
    context.raise_if_cancelled()
    return payload["left"] * payload["right"]


engine = SchedulerEngine(
    store=SQLiteJobStore("quickstart.db"),
    registry=registry,
    workers=4,
    max_pending_jobs=100,
)
engine.start()

job = engine.submit(
    "math.multiply",
    {"left": 6, "right": 7},
    priority=10,
    retry_policy=RetryPolicy(max_attempts=3),
    idempotency_key="multiply-demo-1",
)
print(engine.wait_for(job.id))
print(engine.shutdown())
