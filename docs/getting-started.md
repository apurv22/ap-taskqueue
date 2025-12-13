# Getting Started

## Installation

```bash
git clone https://github.com/apurv/ap-taskqueue
cd ap-taskqueue
uv sync
```

## Define Tasks

Create a file `tasks.py`:

```python
from taskqueue import TaskQueue

tq = TaskQueue(broker_url="redis://localhost:6379/0")

@tq.task(queue="default", max_retries=3)
def add(a: int, b: int) -> int:
    return a + b

@tq.task(queue="default")
async def fetch_url(url: str) -> str:
    import httpx
    async with httpx.AsyncClient() as client:
        resp = await client.get(url)
        return resp.text
```

## Enqueue Tasks

```python
from tasks import add, fetch_url

# Simple enqueue
result = add.delay(2, 3)
print(result.task_id)

# With options
result = add.apply_async(args=(2, 3), priority=8, queue="high")
```

## Start a Worker

```bash
taskqueue worker --app tasks:tq --queues default --concurrency 4
```

## Check Results

```python
result = add.delay(2, 3)
print(result.status)  # PENDING

# Block until done
value = result.get(timeout=10)
print(value)  # 5
```

## Task Chaining

```python
chain = add.s(1, 2) | add.s(3)  # add(1,2) -> result prepended to add(result, 3)
chain.delay()
```
