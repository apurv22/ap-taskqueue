"""Task class, Signature, and Chain for task chaining."""

from __future__ import annotations

import asyncio
import uuid
import time
from typing import Any, TYPE_CHECKING

from taskqueue.message import TaskMessage

if TYPE_CHECKING:
    from taskqueue.app import TaskQueue
    from taskqueue.backend.redis_backend import AsyncResult


class Task:
    """Wraps a callable as a distributed task."""

    def __init__(
        self,
        func: Any,
        name: str,
        app: TaskQueue,
        queue: str = "default",
        max_retries: int = 3,
        retry_backoff: bool = True,
        time_limit: float | None = None,
    ):
        self.func = func
        self.name = name
        self.app = app
        self.queue = queue
        self.max_retries = max_retries
        self.retry_backoff = retry_backoff
        self.time_limit = time_limit
        # Preserve function metadata
        self.__name__ = func.__name__
        self.__module__ = func.__module__
        self.__doc__ = func.__doc__
        self.__wrapped__ = func

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Direct call — behaves like the original function."""
        return self.func(*args, **kwargs)

    def delay(self, *args: Any, **kwargs: Any) -> AsyncResult:
        """Enqueue with default options."""
        return self.apply_async(args=args, kwargs=kwargs)

    def apply_async(
        self,
        args: tuple | list | None = None,
        kwargs: dict | None = None,
        countdown: float | None = None,
        priority: int | None = None,
        queue: str | None = None,
        headers: dict | None = None,
    ) -> AsyncResult:
        """Enqueue with full options."""
        from taskqueue.backend.redis_backend import AsyncResult as AsyncResultCls

        args = tuple(args) if args else ()
        kwargs = kwargs or {}
        eta = None
        if countdown is not None:
            eta = time.time() + countdown

        msg = TaskMessage(
            task_id=str(uuid.uuid4()),
            task_name=self.name,
            args=args,
            kwargs=kwargs,
            queue=queue or self.queue,
            priority=priority if priority is not None else 5,
            max_retries=self.max_retries,
            eta=eta,
            time_limit=self.time_limit,
            headers=headers or {},
        )

        self.app._run_sync(self.app.broker.enqueue(msg))
        return AsyncResultCls(msg.task_id, self.app.backend)

    def s(self, *args: Any, **kwargs: Any) -> Signature:
        """Create a Signature for chaining."""
        return Signature(self, args, kwargs)


class Signature:
    """Lazy task invocation — supports chaining via |."""

    def __init__(self, task: Task, args: tuple = (), kwargs: dict | None = None, options: dict | None = None):
        self.task = task
        self.args = args
        self.kwargs = kwargs or {}
        self.options = options or {}

    def __or__(self, other: Signature | Chain) -> Chain:
        if isinstance(other, Chain):
            return Chain([self] + other.steps)
        return Chain([self, other])

    def delay(self) -> AsyncResult:
        return self.task.apply_async(
            args=self.args,
            kwargs=self.kwargs,
            **self.options,
        )

    def to_dict(self) -> dict:
        return {
            "task_name": self.task.name,
            "args": list(self.args),
            "kwargs": self.kwargs,
            "options": self.options,
        }

    @classmethod
    def from_dict(cls, data: dict, app: TaskQueue) -> Signature:
        task = app._tasks[data["task_name"]]
        return cls(
            task=task,
            args=tuple(data.get("args", ())),
            kwargs=data.get("kwargs", {}),
            options=data.get("options", {}),
        )


class Chain:
    """Chain of tasks — result of each is prepended to the next task's args."""

    def __init__(self, steps: list[Signature]):
        self.steps = steps

    def __or__(self, other: Signature | Chain) -> Chain:
        if isinstance(other, Chain):
            return Chain(self.steps + other.steps)
        return Chain(self.steps + [other])

    def delay(self) -> AsyncResult:
        if not self.steps:
            raise ValueError("Chain has no steps")

        # Serialize remaining steps into headers
        remaining = [s.to_dict() for s in self.steps[1:]]
        first = self.steps[0]
        headers = {"chain": remaining} if remaining else {}

        return first.task.apply_async(
            args=first.args,
            kwargs=first.kwargs,
            headers=headers,
            **first.options,
        )
