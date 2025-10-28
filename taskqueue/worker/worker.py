"""Worker orchestrator with SIGTERM graceful shutdown."""

from __future__ import annotations

import asyncio
import os
import signal
import socket
import time
import uuid

from taskqueue.app import TaskQueue
from taskqueue.queue.dlq import DeadLetterQueue
from taskqueue.worker.executor import TaskExecutor
from taskqueue.worker.pool import AsyncWorkerPool
from taskqueue.worker.retry import RetryPolicy


class Worker:
    def __init__(self, app: TaskQueue, queues: list[str] | None = None, concurrency: int = 4):
        self.app = app
        self.queues = queues or ["default"]
        self.concurrency = concurrency
        self.worker_id = f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        self._pool: AsyncWorkerPool | None = None
        self._should_stop = False

    def start(self) -> None:
        signal.signal(signal.SIGTERM, self._handle_sigterm)
        signal.signal(signal.SIGINT, self._handle_sigterm)
        asyncio.run(self._run())

    def _handle_sigterm(self, signum, frame):
        self._should_stop = True
        if self._pool:
            self._pool._shutdown.set()

    async def _run(self) -> None:
        await self.app.broker.connect()
        await self.app.backend.connect()

        retry_policy = RetryPolicy()
        dlq = DeadLetterQueue(self.app.broker.redis)
        executor = TaskExecutor(
            registry=self.app._tasks,
            broker=self.app.broker,
            backend=self.app.backend,
            retry_policy=retry_policy,
            dlq=dlq,
        )
        self._pool = AsyncWorkerPool(
            concurrency=self.concurrency,
            broker=self.app.broker,
            executor=executor,
        )

        # Register worker
        await self.app.broker.register_worker(self.worker_id, {
            "hostname": socket.gethostname(),
            "pid": os.getpid(),
            "concurrency": self.concurrency,
            "started_at": time.time(),
            "queues": ",".join(self.queues),
            "tasks_executed": 0,
        })

        # Start scheduled task promoter
        promoter = asyncio.create_task(self._promote_loop())

        try:
            await self._pool.run(self.queues)
        finally:
            # Graceful shutdown
            if self._pool._in_flight:
                await asyncio.shield(
                    asyncio.gather(*self._pool._in_flight, return_exceptions=True)
                )

            promoter.cancel()
            try:
                await promoter
            except asyncio.CancelledError:
                pass

            await self.app.broker.unregister_worker(self.worker_id)
            await self.app.broker.close()
            await self.app.backend.close()

    async def _promote_loop(self) -> None:
        """Periodically promote scheduled tasks whose ETA has passed."""
        while not self._should_stop:
            try:
                await self.app.broker.promote_scheduled()
            except Exception:
                pass
            await asyncio.sleep(1.0)
