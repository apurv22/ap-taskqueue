"""Dead letter queue for failed tasks."""

from __future__ import annotations

import json
import time
import traceback as tb_module

import redis.asyncio as aioredis

from taskqueue.broker.base import AbstractBroker
from taskqueue.message import TaskMessage


class DeadLetterQueue:
    PREFIX = "taskqueue"

    def __init__(self, redis_client: aioredis.Redis):
        self._redis = redis_client

    def _dlq_key(self, queue: str) -> str:
        return f"{self.PREFIX}:dlq:{queue}"

    async def push(self, message: TaskMessage, exc: Exception) -> None:
        entry = {
            "message": message.serialize().hex(),
            "task_id": message.task_id,
            "task_name": message.task_name,
            "error": str(exc),
            "traceback": "".join(tb_module.format_exception(type(exc), exc, exc.__traceback__)),
            "failed_at": time.time(),
            "retries": message.retries,
            "queue": message.queue,
        }
        await self._redis.lpush(self._dlq_key(message.queue), json.dumps(entry))

    async def pop(self, queue: str) -> TaskMessage | None:
        raw = await self._redis.rpop(self._dlq_key(queue))
        if raw is None:
            return None
        entry = json.loads(raw)
        msg = TaskMessage.deserialize(bytes.fromhex(entry["message"]))
        msg.retries = 0
        return msg

    async def list(self, queue: str, limit: int = 20) -> list[dict]:
        raw_entries = await self._redis.lrange(self._dlq_key(queue), 0, limit - 1)
        entries = []
        for raw in raw_entries:
            data = json.loads(raw)
            entries.append({
                "task_id": data["task_id"],
                "task_name": data["task_name"],
                "failure_reason": data["error"],
                "failed_at": data["failed_at"],
                "retries": data["retries"],
            })
        return entries

    async def length(self, queue: str) -> int:
        return await self._redis.llen(self._dlq_key(queue))

    async def retry_all(self, queue: str, broker: AbstractBroker) -> int:
        count = 0
        while True:
            msg = await self.pop(queue)
            if msg is None:
                break
            await broker.enqueue(msg)
            count += 1
        return count
