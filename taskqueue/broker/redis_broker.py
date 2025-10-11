"""Redis-backed broker using LIST + ZSET + scheduled tasks."""

from __future__ import annotations

import json
import time

import redis.asyncio as aioredis

from taskqueue.broker.base import AbstractBroker
from taskqueue.message import TaskMessage


class RedisBroker(AbstractBroker):
    PREFIX = "taskqueue"

    def __init__(self, url: str = "redis://localhost:6379/0", redis_client: aioredis.Redis | None = None):
        self._url = url
        self._redis: aioredis.Redis | None = redis_client

    @property
    def redis(self) -> aioredis.Redis:
        assert self._redis is not None, "Broker not connected"
        return self._redis

    async def connect(self) -> None:
        if self._redis is None:
            self._redis = aioredis.from_url(self._url, decode_responses=False)

    async def close(self) -> None:
        if self._redis is not None:
            await self._redis.aclose()
            self._redis = None

    def _queue_key(self, queue: str) -> str:
        return f"{self.PREFIX}:queue:{queue}"

    def _priority_key(self, queue: str) -> str:
        return f"{self.PREFIX}:priority:{queue}"

    def _scheduled_key(self) -> str:
        return f"{self.PREFIX}:scheduled"

    def _priority_score(self, priority: int) -> float:
        return (10 - priority) * 1e12 + time.time() * 1000

    async def enqueue(self, message: TaskMessage) -> None:
        data = message.serialize()
        await self.redis.sadd(f"{self.PREFIX}:queues", message.queue)
        if message.eta and message.eta > time.time():
            await self.enqueue_scheduled(message)
        elif message.priority != 5:
            score = self._priority_score(message.priority)
            await self.redis.zadd(self._priority_key(message.queue), {data: score})
        else:
            await self.redis.lpush(self._queue_key(message.queue), data)

    async def enqueue_scheduled(self, message: TaskMessage) -> None:
        data = message.serialize()
        eta = message.eta or time.time()
        await self.redis.zadd(self._scheduled_key(), {data: eta})

    async def dequeue(self, queues: list[str], timeout: float = 5.0) -> TaskMessage | None:
        # Check priority ZSETs first
        for queue in queues:
            result = await self.redis.zpopmin(self._priority_key(queue), count=1)
            if result:
                return TaskMessage.deserialize(result[0][0])

        # Fall back to blocking BRPOP across all LIST queues
        keys = [self._queue_key(q) for q in queues]
        result = await self.redis.brpop(keys, timeout=max(1, int(timeout)))
        if result:
            return TaskMessage.deserialize(result[1])
        return None

    async def promote_scheduled(self) -> int:
        """Move scheduled tasks whose ETA has passed into their queues."""
        now = time.time()
        key = self._scheduled_key()
        tasks = await self.redis.zrangebyscore(key, "-inf", now)
        count = 0
        for data in tasks:
            msg = TaskMessage.deserialize(data)
            msg.eta = None
            await self.redis.zrem(key, data)
            await self.enqueue(msg)
            count += 1
        return count

    async def queue_length(self, queue: str) -> int:
        list_len = await self.redis.llen(self._queue_key(queue))
        zset_len = await self.redis.zcard(self._priority_key(queue))
        return list_len + zset_len

    async def purge(self, queue: str) -> int:
        length = await self.queue_length(queue)
        await self.redis.delete(self._queue_key(queue))
        await self.redis.delete(self._priority_key(queue))
        return length

    async def register_worker(self, worker_id: str, info: dict) -> None:
        await self.redis.sadd(f"{self.PREFIX}:workers", worker_id)
        await self.redis.hset(
            f"{self.PREFIX}:worker:{worker_id}",
            mapping={k: json.dumps(v) if isinstance(v, (dict, list)) else str(v) for k, v in info.items()},
        )

    async def unregister_worker(self, worker_id: str) -> None:
        await self.redis.srem(f"{self.PREFIX}:workers", worker_id)
        await self.redis.delete(f"{self.PREFIX}:worker:{worker_id}")

    async def get_workers(self) -> list[dict]:
        worker_ids = await self.redis.smembers(f"{self.PREFIX}:workers")
        workers = []
        for wid in worker_ids:
            wid_str = wid.decode() if isinstance(wid, bytes) else wid
            data = await self.redis.hgetall(f"{self.PREFIX}:worker:{wid_str}")
            if data:
                info = {
                    (k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v)
                    for k, v in data.items()
                }
                info["id"] = wid_str
                workers.append(info)
        return workers
