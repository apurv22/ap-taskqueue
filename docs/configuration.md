# Configuration

## TaskQueue Options

```python
from taskqueue import TaskQueue

tq = TaskQueue(
    broker_url="redis://localhost:6379/0",   # Redis URL for the broker
    backend_url="redis://localhost:6379/1",   # Redis URL for results (defaults to broker_url)
    result_ttl=3600,                          # Result TTL in seconds (default: 3600)
)
```

## Task Options

```python
@tq.task(
    queue="default",        # Queue name (default: "default")
    max_retries=3,          # Max retry attempts (default: 3)
    retry_backoff=True,     # Use exponential backoff (default: True)
    time_limit=300.0,       # Task timeout in seconds (default: None)
)
def my_task():
    pass
```

## Worker Options

```bash
taskqueue worker \
    --app mymodule:tq \       # Required: app instance path
    --queues high,normal,low \ # Queues to consume (default: "default")
    --concurrency 8            # Concurrent workers (default: 4)
```

## Priority Levels

Priority is an integer from 0 (lowest) to 10 (highest). Named tiers:

| Tier   | Priority Value |
|--------|---------------|
| HIGH   | 8             |
| NORMAL | 5             |
| LOW    | 2             |

```python
result = my_task.apply_async(args=(1,), priority=10)  # Highest priority
```

## Retry Policy

Exponential backoff with jitter:

- Base delay: 1 second
- Max delay: 600 seconds (10 minutes)
- Formula: `min(600, 1 * 2^attempt) + random(0, 1)`
- Delays: ~1s, 2s, 4s, 8s, 16s, 32s, ...

To prevent retries on specific errors:

```python
from taskqueue.exceptions import NoRetryError

@tq.task(max_retries=5)
def my_task():
    if fatal_condition:
        raise NoRetryError("This should not be retried")
```
