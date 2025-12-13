# API Reference

## TaskQueue

```python
class TaskQueue:
    def __init__(self, broker_url, backend_url=None, result_ttl=3600)
    def task(self, queue="default", max_retries=3, retry_backoff=True, time_limit=None) -> Callable
    async def connect() -> None
    async def close() -> None
```

## Task

```python
class Task:
    name: str                          # Auto-generated: "module.qualname"
    func: Callable                     # Original function
    queue: str                         # Default queue
    max_retries: int                   # Max retry attempts

    def __call__(*args, **kwargs)      # Direct call (no queue)
    def delay(*args, **kwargs) -> AsyncResult
    def apply_async(args=None, kwargs=None, countdown=None, priority=None, queue=None) -> AsyncResult
    def s(*args, **kwargs) -> Signature
```

## AsyncResult

```python
class AsyncResult:
    task_id: str
    status: str                        # PENDING | STARTED | SUCCESS | FAILURE

    def ready() -> bool
    def successful() -> bool
    def get(timeout=None) -> Any       # Sync, blocks until done
    async def get_async(timeout=None) -> Any
```

## Signature & Chain

```python
class Signature:
    def __or__(other) -> Chain         # task1.s(x) | task2.s()
    def delay() -> AsyncResult

class Chain:
    def __or__(other) -> Chain         # chain | task3.s()
    def delay() -> AsyncResult         # Enqueues first, chains via headers
```

## Exceptions

```python
class TaskError(Exception)             # Base
class RetryError(TaskError)            # Explicit retry trigger
class MaxRetriesExceeded(TaskError)    # Max retries reached
class NoRetryError(TaskError)          # Skip retries, go to DLQ
```

## Dashboard Endpoints

```
GET    /queues                 → List all queues with depths
GET    /queues/{name}          → Queue detail
GET    /workers                → List active workers
GET    /tasks/{task_id}        → Task status and result
GET    /dlq                    → List DLQ entries
POST   /dlq/{task_id}/retry    → Re-enqueue from DLQ
DELETE /queues/{name}/purge    → Purge all messages
```

## CLI Commands

```bash
taskqueue worker --app module:tq --queues q1,q2 --concurrency 4
taskqueue inspect --app module:tq [queue]
taskqueue purge <queue> --app module:tq
taskqueue retry-dlq --app module:tq
```
