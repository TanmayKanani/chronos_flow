import time

from chronosflow import SchedulerEngine, SQLiteJobStore, TaskRegistry

registry = TaskRegistry()


@registry.register("video.transcode")
def transcode(context, payload):
    for chunk in range(payload["chunks"]):
        context.raise_if_cancelled()
        time.sleep(0.05)
    return {"status": "complete"}


engine = SchedulerEngine(
    store=SQLiteJobStore("shutdown-demo.db"),
    registry=registry,
    workers=2,
    max_pending_jobs=20,
)
engine.start()
for _ in range(4):
    engine.submit("video.transcode", {"chunks": 10})

time.sleep(0.1)
print(engine.shutdown(timeout=2, drain=True))
