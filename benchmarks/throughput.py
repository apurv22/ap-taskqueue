"""Benchmark: tasks/sec at various concurrency levels.

Requires a running Redis instance.
"""

from __future__ import annotations

import asyncio
import time

from taskqueue.app import TaskQueue
from taskqueue.message import TaskMessage
from taskqueue.queue.dlq import DeadLetterQueue
from taskqueue.worker.executor import TaskExecutor
from taskqueue.worker.pool import AsyncWorkerPool
from taskqueue.worker.retry import RetryPolicy


async def benchmark(concurrency: int, num_tasks: int) -> dict:
    tq = TaskQueue(broker_url="redis://localhost:6379/1")
    await tq.broker.connect()
    await tq.backend.connect()
    await tq.broker.purge("bench")

    @tq.task(queue="bench")
    async def noop(x: int) -> int:
        return x

    # Enqueue tasks
    t0 = time.monotonic()
    for i in range(num_tasks):
        msg = TaskMessage(task_name=noop.name, args=(i,), queue="bench")
        await tq.broker.enqueue(msg)
    enqueue_time = time.monotonic() - t0

    # Process tasks
    dlq = DeadLetterQueue(tq.broker.redis)
    executor = TaskExecutor(
        registry=tq._tasks,
        broker=tq.broker,
        backend=tq.backend,
        retry_policy=RetryPolicy(),
        dlq=dlq,
    )
    pool = AsyncWorkerPool(concurrency=concurrency, broker=tq.broker, executor=executor)

    t0 = time.monotonic()
    pool_task = asyncio.create_task(pool.run(["bench"]))

    # Wait until all tasks are processed
    while await tq.broker.queue_length("bench") > 0:
        await asyncio.sleep(0.1)
    await asyncio.sleep(0.5)  # Let in-flight tasks finish

    await pool.shutdown(graceful=True)
    pool_task.cancel()
    try:
        await pool_task
    except asyncio.CancelledError:
        pass
    process_time = time.monotonic() - t0

    await tq.broker.purge("bench")
    await tq.close()

    return {
        "concurrency": concurrency,
        "num_tasks": num_tasks,
        "enqueue_rate": num_tasks / enqueue_time,
        "process_rate": num_tasks / process_time,
        "enqueue_time": enqueue_time,
        "process_time": process_time,
    }


async def main():
    num_tasks = 1000
    results = []

    for concurrency in [1, 2, 4, 8, 16]:
        print(f"Running benchmark: concurrency={concurrency}, tasks={num_tasks}")
        result = await benchmark(concurrency, num_tasks)
        results.append(result)

    # Output markdown table
    print("\n## Throughput Benchmark\n")
    print("| Concurrency | Tasks | Enqueue (tasks/s) | Process (tasks/s) |")
    print("|-------------|-------|--------------------|-------------------|")
    for r in results:
        print(
            f"| {r['concurrency']:>11} "
            f"| {r['num_tasks']:>5} "
            f"| {r['enqueue_rate']:>18.1f} "
            f"| {r['process_rate']:>17.1f} |"
        )


if __name__ == "__main__":
    asyncio.run(main())
