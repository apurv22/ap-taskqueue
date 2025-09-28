# ap-taskqueue

A lightweight distributed task queue for Python, similar to Celery but built from scratch.

## Features

- `@task` decorator that registers functions as distributed tasks
- Redis-backed broker (FIFO lists + priority sorted sets)
- Async worker pool with configurable concurrency
- Retry with exponential backoff + jitter
- Dead letter queue (DLQ) with re-queue support
- Result backend (Redis, TTL-managed)
- Task chaining via Signatures
- FastAPI monitoring dashboard
- Click CLI: `taskqueue worker | inspect | purge | retry-dlq`

## Installation

```bash
uv sync
```

## Quick Start

```python
from taskqueue import TaskQueue

tq = TaskQueue(broker_url="redis://localhost:6379/0")

@tq.task(queue="high", max_retries=3, retry_backoff=True)
def send_email(to: str, subject: str, body: str) -> bool:
    return True

# Enqueue
result = send_email.delay("user@example.com", "Hello", "World")

# Async with options
result2 = send_email.apply_async(
    args=["a@b.com", "Test", "Body"],
    countdown=30,
    priority=8,
)

# Check result
print(result.status)   # PENDING | STARTED | SUCCESS | FAILURE
print(result.get(timeout=10))  # blocks until done or timeout

# Chain tasks
from taskqueue import task
(task1.s(arg1) | task2.s()).delay()
```

## CLI

```bash
# Start a worker
taskqueue worker --queues high,normal,low --concurrency 4 --app mymodule:tq

# Inspect queues
taskqueue inspect --app mymodule:tq

# Purge a queue
taskqueue purge high --app mymodule:tq

# Retry all DLQ tasks
taskqueue retry-dlq --app mymodule:tq
```

## Running Tests

```bash
uv run pytest tests/ -v
```

All tests use `fakeredis` — no real Redis needed for unit tests.

## Architecture

```
taskqueue/
├── __init__.py             # Exports: TaskQueue, Task
├── app.py                  # TaskQueue class — entry point
├── task.py                 # Task class + Signature/Chain
├── message.py              # TaskMessage + msgpack serialization
├── exceptions.py           # TaskError, RetryError, MaxRetriesExceeded, NoRetryError
├── broker/
│   ├── base.py             # AbstractBroker
│   └── redis_broker.py     # RedisBroker — LIST + ZSET
├── backend/
│   ├── base.py             # AbstractResultBackend
│   └── redis_backend.py    # RedisResultBackend + AsyncResult
├── queue/
│   ├── priority.py         # PriorityQueue (high/normal/low tiers)
│   └── dlq.py              # DeadLetterQueue
├── worker/
│   ├── worker.py           # Worker orchestrator + SIGTERM handler
│   ├── pool.py             # AsyncWorkerPool with asyncio.Semaphore
│   ├── executor.py         # TaskExecutor — async/sync handling
│   └── retry.py            # RetryPolicy — exponential backoff + jitter
├── dashboard/
│   └── api.py              # FastAPI monitoring dashboard
└── cli/
    └── commands.py          # Click CLI
```

## License

MIT
