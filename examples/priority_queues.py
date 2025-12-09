"""Priority queue example for ap-taskqueue."""

from taskqueue import TaskQueue

tq = TaskQueue(broker_url="redis://localhost:6379/0")


@tq.task(queue="high", max_retries=1)
def critical_alert(message: str) -> str:
    print(f"CRITICAL: {message}")
    return f"Alert sent: {message}"


@tq.task(queue="normal")
def process_report(report_id: int) -> dict:
    print(f"Processing report #{report_id}")
    return {"report_id": report_id, "status": "done"}


@tq.task(queue="low")
def cleanup_logs(days: int) -> int:
    print(f"Cleaning up logs older than {days} days")
    return days


if __name__ == "__main__":
    # High priority — dequeued first
    r1 = critical_alert.apply_async(args=["Server down!"], priority=10)

    # Normal priority
    r2 = process_report.delay(42)

    # Low priority — dequeued last
    r3 = cleanup_logs.apply_async(args=[30], priority=2)

    print(f"High priority task: {r1.task_id}")
    print(f"Normal priority task: {r2.task_id}")
    print(f"Low priority task: {r3.task_id}")
