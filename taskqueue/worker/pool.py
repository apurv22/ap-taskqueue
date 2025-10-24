"""Async worker pool with semaphore-based concurrency."""

from __future__ import annotations

import asyncio

from taskqueue.broker.base import AbstractBroker
from taskqueue.worker.executor import TaskExecutor


class AsyncWorkerPool:
    def __init__(self, concurrency: int, broker: AbstractBroker, executor: TaskExecutor):
        self.concurrency = concurrency
        self._broker = broker
        self._executor = executor
        self._semaphore = asyncio.Semaphore(concurrency)
        self._shutdown = asyncio.Event()
        self._in_flight: set[asyncio.Task] = set()

    async def run(self, queues: list[str]) -> None:
        while not self._shutdown.is_set():
            await self._semaphore.acquire()

            if self._shutdown.is_set():
                self._semaphore.release()
                break

            try:
                msg = await self._broker.dequeue(queues, timeout=1.0)
            except Exception:
                self._semaphore.release()
                if self._shutdown.is_set():
                    break
                continue

            if msg is None:
                self._semaphore.release()
                continue

            task = asyncio.create_task(self._run_task(msg))
            self._in_flight.add(task)
            task.add_done_callback(self._task_done)

    async def _run_task(self, msg) -> None:
        try:
            await self._executor.execute(msg)
        finally:
            self._semaphore.release()

    def _task_done(self, task: asyncio.Task) -> None:
        self._in_flight.discard(task)

    async def shutdown(self, graceful: bool = True) -> None:
        self._shutdown.set()
        if graceful and self._in_flight:
            await asyncio.shield(
                asyncio.gather(*self._in_flight, return_exceptions=True)
            )
