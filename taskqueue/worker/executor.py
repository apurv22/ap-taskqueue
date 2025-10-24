"""Task executor — handles async and sync task execution."""

from __future__ import annotations

import asyncio
import inspect
import time
import traceback
import uuid
from functools import partial
from typing import Any

from taskqueue.backend.base import AbstractResultBackend
from taskqueue.broker.base import AbstractBroker
from taskqueue.message import TaskMessage
from taskqueue.queue.dlq import DeadLetterQueue
from taskqueue.task import Task
from taskqueue.worker.retry import RetryPolicy


class TaskExecutor:
    def __init__(
        self,
        registry: dict[str, Task],
        broker: AbstractBroker,
        backend: AbstractResultBackend,
        retry_policy: RetryPolicy,
        dlq: DeadLetterQueue,
    ):
        self._registry = registry
        self._broker = broker
        self._backend = backend
        self._retry_policy = retry_policy
        self._dlq = dlq

    async def execute(self, message: TaskMessage) -> None:
        task = self._registry.get(message.task_name)
        if task is None:
            await self._backend.set_failure(
                message.task_id,
                KeyError(f"Unknown task: {message.task_name}"),
            )
            return

        func = task.func
        await self._backend.set_status(message.task_id, "STARTED")
        start = time.monotonic()

        try:
            if inspect.iscoroutinefunction(func):
                coro = func(*message.args, **message.kwargs)
            else:
                loop = asyncio.get_event_loop()
                coro = loop.run_in_executor(
                    None,
                    partial(func, *message.args, **message.kwargs),
                )

            if message.time_limit:
                result = await asyncio.wait_for(coro, timeout=message.time_limit)
            else:
                result = await coro

            runtime_ms = int((time.monotonic() - start) * 1000)
            await self._backend.set_result(message.task_id, result, runtime_ms)

            # Chain propagation
            chain = message.headers.get("chain")
            if chain and len(chain) > 0:
                await self._propagate_chain(result, chain, message)

        except Exception as exc:
            runtime_ms = int((time.monotonic() - start) * 1000)
            if self._retry_policy.should_retry(message, exc):
                message.retries += 1
                delay = self._retry_policy.get_delay(message.retries)
                message.eta = time.time() + delay
                await self._broker.enqueue_scheduled(message)
            else:
                await self._dlq.push(message, exc)
                await self._backend.set_failure(message.task_id, exc)

    async def _propagate_chain(self, result: Any, chain: list[dict], source_msg: TaskMessage) -> None:
        next_sig = chain[0]
        remaining = chain[1:]

        next_args = [result] + list(next_sig.get("args", []))
        headers = {"chain": remaining} if remaining else {}

        next_msg = TaskMessage(
            task_id=str(uuid.uuid4()),
            task_name=next_sig["task_name"],
            args=tuple(next_args),
            kwargs=next_sig.get("kwargs", {}),
            queue=next_sig.get("options", {}).get("queue", source_msg.queue),
            priority=next_sig.get("options", {}).get("priority", 5),
            headers=headers,
        )
        await self._broker.enqueue(next_msg)
