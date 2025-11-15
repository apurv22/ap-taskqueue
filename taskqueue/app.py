"""TaskQueue — main entry point for users."""

from __future__ import annotations

import asyncio
import threading
from typing import Any, Callable

from taskqueue.broker.redis_broker import RedisBroker
from taskqueue.backend.redis_backend import RedisResultBackend
from taskqueue.task import Task


class TaskQueue:
    """Central task queue application."""

    def __init__(
        self,
        broker_url: str = "redis://localhost:6379/0",
        backend_url: str | None = None,
        result_ttl: int = 3600,
    ):
        self.broker_url = broker_url
        self.backend_url = backend_url or broker_url
        self.result_ttl = result_ttl

        self.broker = RedisBroker(url=self.broker_url)
        self.backend = RedisResultBackend(url=self.backend_url, ttl=self.result_ttl)
        self._tasks: dict[str, Task] = {}

        # Background event loop for sync-to-async bridge
        self._bg_loop: asyncio.AbstractEventLoop | None = None
        self._bg_thread: threading.Thread | None = None
        self._connected = False

    def _ensure_bg_loop(self) -> asyncio.AbstractEventLoop:
        if self._bg_loop is None or not self._bg_loop.is_running():
            self._bg_loop = asyncio.new_event_loop()
            self._bg_thread = threading.Thread(
                target=self._bg_loop.run_forever,
                daemon=True,
                name="taskqueue-bg-loop",
            )
            self._bg_thread.start()
        return self._bg_loop

    def _run_sync(self, coro: Any) -> Any:
        """Run an async coroutine from sync context."""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        if loop and loop.is_running():
            # Inside an async context — use bg loop
            bg_loop = self._ensure_bg_loop()
            future = asyncio.run_coroutine_threadsafe(coro, bg_loop)
            return future.result(timeout=30)
        else:
            # No running loop — just use asyncio.run
            return asyncio.run(coro)

    async def _ensure_connected(self) -> None:
        if not self._connected:
            await self.broker.connect()
            await self.backend.connect()
            self._connected = True

    def task(
        self,
        queue: str = "default",
        max_retries: int = 3,
        retry_backoff: bool = True,
        time_limit: float | None = None,
    ) -> Callable:
        """Decorator to register a function as a distributed task."""

        def decorator(func: Callable) -> Task:
            name = f"{func.__module__}.{func.__qualname__}"
            t = Task(
                func=func,
                name=name,
                app=self,
                queue=queue,
                max_retries=max_retries,
                retry_backoff=retry_backoff,
                time_limit=time_limit,
            )
            self._tasks[name] = t
            return t

        return decorator

    async def connect(self) -> None:
        await self._ensure_connected()

    async def close(self) -> None:
        await self.broker.close()
        await self.backend.close()
        self._connected = False
        if self._bg_loop and self._bg_loop.is_running():
            self._bg_loop.call_soon_threadsafe(self._bg_loop.stop)
        if self._bg_thread:
            self._bg_thread.join(timeout=5)

    def configure_from_redis(self, redis_client: Any) -> None:
        """Configure broker and backend from a pre-existing redis client (useful for testing)."""
        self.broker = RedisBroker(redis_client=redis_client)
        self.backend = RedisResultBackend(redis_client=redis_client)
        self._connected = True
