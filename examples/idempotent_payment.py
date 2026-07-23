from chronosflow import RetryPolicy, SchedulerEngine, SQLiteJobStore, TaskRegistry

registry = TaskRegistry()
handler_runs = 0
payment_calls = 0


@registry.register("payment.capture")
def capture(context, payload):
    global handler_runs, payment_calls
    handler_runs += 1

    def gateway(stable_idempotency_key: str):
        global payment_calls
        payment_calls += 1
        return {
            "payment_id": "pay_demo_001",
            "idempotency_key": stable_idempotency_key,
        }

    result = context.run_once("gateway-capture", gateway)
    if handler_runs == 1:
        raise RuntimeError("simulated crash after receiving payment result")
    return result


engine = SchedulerEngine(
    store=SQLiteJobStore("payment-demo.db"),
    registry=registry,
    workers=1,
    max_pending_jobs=10,
)
engine.start()
job = engine.submit(
    "payment.capture",
    {"amount": 999},
    idempotency_key="checkout-42",
    retry_policy=RetryPolicy(
        max_attempts=2,
        base_delay_seconds=0,
        max_delay_seconds=0,
        jitter=False,
    ),
)
print(engine.wait_for(job.id))
print({"handler_runs": handler_runs, "payment_calls": payment_calls})
engine.shutdown()
