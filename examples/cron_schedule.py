from chronosflow import SchedulerEngine, SQLiteJobStore, TaskRegistry

registry = TaskRegistry()


@registry.register("metrics.rollup")
def rollup(context, payload):
    return {"rolled_up": payload["tenant"]}


engine = SchedulerEngine(
    store=SQLiteJobStore("cron-demo.db"),
    registry=registry,
)
engine.schedule_cron(
    "metrics.rollup",
    "*/5 * * * *",
    {"tenant": "demo"},
    idempotency_prefix="metrics-rollup-demo",
)
engine.start()
print("Scheduler running. Stop it with Ctrl+C in your application lifecycle.")
