"""Benchmark: p50/p95/p99 enqueue-to-execute latency.

Requires a running Redis instance.
"""

from __future__ import annotations

import asyncio
import statistics
import time

from taskqueue.app import TaskQueue
from taskqueue.message import TaskMessage
from taskqueue.queue.dlq import DeadLetterQueue
from taskqueue.worker.executor import TaskExecutor
from taskqueue.worker.pool import AsyncWorkerPool
from taskqueue.worker.retry import RetryPolicy


async def benchmark_latency(concurrency: int, num_tasks: int) -> dict:
    tq = TaskQueue(broker_url="redis://localhost:6379/1")
    await tq.broker.connect()
    await tq.backend.connect()
    await tq.broker.purge("latency")

    latencies: list[float] = []

    @tq.task(queue="latency")
    async def measure(enqueue_time: float) -> float:
        latency = time.monotonic() - enqueue_time
        latencies.append(latency)
        return latency

    dlq = DeadLetterQueue(tq.broker.redis)
    executor = TaskExecutor(
        registry=tq._tasks,
        broker=tq.broker,
        backend=tq.backend,
        retry_policy=RetryPolicy(),
        dlq=dlq,
    )
    pool = AsyncWorkerPool(concurrency=concurrency, broker=tq.broker, executor=executor)
    pool_task = asyncio.create_task(pool.run(["latency"]))

    # Enqueue tasks with timestamps
    for i in range(num_tasks):
        msg = TaskMessage(
            task_name=measure.name,
            args=(time.monotonic(),),
            queue="latency",
        )
        await tq.broker.enqueue(msg)

    # Wait for processing
    while await tq.broker.queue_length("latency") > 0:
        await asyncio.sleep(0.1)
    await asyncio.sleep(1)

    await pool.shutdown(graceful=True)
    pool_task.cancel()
    try:
        await pool_task
    except asyncio.CancelledError:
        pass

    await tq.broker.purge("latency")
    await tq.close()

    if latencies:
        sorted_lat = sorted(latencies)
        n = len(sorted_lat)
        return {
            "concurrency": concurrency,
            "num_tasks": num_tasks,
            "p50_ms": sorted_lat[int(n * 0.5)] * 1000,
            "p95_ms": sorted_lat[int(n * 0.95)] * 1000,
            "p99_ms": sorted_lat[int(n * 0.99)] * 1000,
            "mean_ms": statistics.mean(sorted_lat) * 1000,
        }
    return {"concurrency": concurrency, "num_tasks": num_tasks, "error": "no data"}


async def main():
    num_tasks = 500
    results = []

    for concurrency in [1, 4, 8]:
        print(f"Running latency benchmark: concurrency={concurrency}")
        result = await benchmark_latency(concurrency, num_tasks)
        results.append(result)

    print("\n## Latency Benchmark\n")
    print("| Concurrency | Tasks | p50 (ms) | p95 (ms) | p99 (ms) | Mean (ms) |")
    print("|-------------|-------|----------|----------|----------|-----------|")
    for r in results:
        if "error" not in r:
            print(
                f"| {r['concurrency']:>11} "
                f"| {r['num_tasks']:>5} "
                f"| {r['p50_ms']:>8.2f} "
                f"| {r['p95_ms']:>8.2f} "
                f"| {r['p99_ms']:>8.2f} "
                f"| {r['mean_ms']:>9.2f} |"
            )


if __name__ == "__main__":
    asyncio.run(main())
