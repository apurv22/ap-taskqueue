"""Redis-backed result backend with AsyncResult."""

from __future__ import annotations

import asyncio
import json
import traceback
import time
from typing import Any

import redis.asyncio as aioredis

from taskqueue.backend.base import AbstractResultBackend


class RedisResultBackend(AbstractResultBackend):
    PREFIX = "taskqueue"

    def __init__(
        self,
        url: str = "redis://localhost:6379/0",
        redis_client: aioredis.Redis | None = None,
        ttl: int = 3600,
    ):
        self._url = url
        self._redis: aioredis.Redis | None = redis_client
        self._ttl = ttl

    @property
    def redis(self) -> aioredis.Redis:
        assert self._redis is not None, "Backend not connected"
        return self._redis

    async def connect(self) -> None:
        if self._redis is None:
            self._redis = aioredis.from_url(self._url, decode_responses=False)

    async def close(self) -> None:
        if self._redis is not None:
            await self._redis.aclose()
            self._redis = None

    def _result_key(self, task_id: str) -> str:
        return f"{self.PREFIX}:result:{task_id}"

    async def set_status(self, task_id: str, status: str) -> None:
        key = self._result_key(task_id)
        existing = await self.redis.get(key)
        if existing:
            data = json.loads(existing)
            data["status"] = status
        else:
            data = {"status": status, "result": None, "traceback": None, "runtime_ms": None, "task_name": None}
        await self.redis.set(key, json.dumps(data), ex=self._ttl)

    async def set_result(self, task_id: str, result: Any, runtime_ms: int) -> None:
        key = self._result_key(task_id)
        data = {
            "status": "SUCCESS",
            "result": result,
            "traceback": None,
            "runtime_ms": runtime_ms,
            "task_name": None,
        }
        # Preserve task_name if it was set earlier
        existing = await self.redis.get(key)
        if existing:
            old = json.loads(existing)
            data["task_name"] = old.get("task_name")
        await self.redis.set(key, json.dumps(data), ex=self._ttl)

    async def set_failure(self, task_id: str, exc: Exception) -> None:
        key = self._result_key(task_id)
        data = {
            "status": "FAILURE",
            "result": None,
            "traceback": "".join(traceback.format_exception(type(exc), exc, exc.__traceback__)),
            "runtime_ms": None,
            "task_name": None,
        }
        existing = await self.redis.get(key)
        if existing:
            old = json.loads(existing)
            data["task_name"] = old.get("task_name")
            data["runtime_ms"] = old.get("runtime_ms")
        await self.redis.set(key, json.dumps(data), ex=self._ttl)

    async def get_result(self, task_id: str) -> dict | None:
        key = self._result_key(task_id)
        raw = await self.redis.get(key)
        if raw is None:
            return None
        return json.loads(raw)

    async def get_status(self, task_id: str) -> str:
        result = await self.get_result(task_id)
        if result is None:
            return "PENDING"
        return result["status"]


class AsyncResult:
    """Handle for retrieving the result of an enqueued task."""

    def __init__(self, task_id: str, backend: RedisResultBackend):
        self.task_id = task_id
        self._backend = backend
        self._status = "PENDING"
        self._result: Any = None
        self._traceback: str | None = None

    @property
    def status(self) -> str:
        return self._status

    def ready(self) -> bool:
        return self._status in ("SUCCESS", "FAILURE")

    def successful(self) -> bool:
        return self._status == "SUCCESS"

    async def _refresh(self) -> None:
        data = await self._backend.get_result(self.task_id)
        if data:
            self._status = data["status"]
            self._result = data.get("result")
            self._traceback = data.get("traceback")

    async def get_async(self, timeout: float | None = None) -> Any:
        """Poll until result is ready or timeout expires."""
        deadline = time.monotonic() + timeout if timeout else None
        delay = 0.1
        while True:
            await self._refresh()
            if self.ready():
                if self._status == "FAILURE":
                    raise Exception(f"Task {self.task_id} failed: {self._traceback}")
                return self._result
            if deadline and time.monotonic() >= deadline:
                raise TimeoutError(f"Task {self.task_id} did not complete within {timeout}s")
            await asyncio.sleep(delay)
            delay = min(delay * 2, 2.0)

    def get(self, timeout: float | None = None) -> Any:
        """Synchronous wrapper for get_async. Uses the app's bg loop if available."""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        if loop and loop.is_running():
            # We're inside an async context — can't block. Caller should use get_async.
            raise RuntimeError("Use 'await result.get_async()' inside async context")
        return asyncio.run(self.get_async(timeout=timeout))
