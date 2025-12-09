"""Basic usage example for ap-taskqueue."""

from taskqueue import TaskQueue

tq = TaskQueue(broker_url="redis://localhost:6379/0")


@tq.task(queue="default", max_retries=3, retry_backoff=True)
def send_email(to: str, subject: str, body: str) -> bool:
    print(f"Sending email to {to}: {subject}")
    return True


@tq.task(queue="default")
async def process_data(data: dict) -> dict:
    print(f"Processing: {data}")
    return {"processed": True, **data}


if __name__ == "__main__":
    # Enqueue tasks
    result = send_email.delay("user@example.com", "Hello", "World")
    print(f"Task ID: {result.task_id}")
    print(f"Status: {result.status}")

    # Async with options
    result2 = send_email.apply_async(
        args=["a@b.com", "Test", "Body"],
        countdown=30,
        priority=8,
    )
    print(f"Scheduled task ID: {result2.task_id}")

    # Direct call still works
    assert send_email("test@test.com", "Direct", "Call") is True
    print("Direct call works!")
