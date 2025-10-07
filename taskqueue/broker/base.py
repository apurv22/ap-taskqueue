"""Abstract broker interface."""

from __future__ import annotations

from abc import ABC, abstractmethod

from taskqueue.message import TaskMessage


class AbstractBroker(ABC):
    @abstractmethod
    async def connect(self) -> None: ...

    @abstractmethod
    async def close(self) -> None: ...

    @abstractmethod
    async def enqueue(self, message: TaskMessage) -> None: ...

    @abstractmethod
    async def enqueue_scheduled(self, message: TaskMessage) -> None: ...

    @abstractmethod
    async def dequeue(self, queues: list[str], timeout: float = 5.0) -> TaskMessage | None: ...

    @abstractmethod
    async def promote_scheduled(self) -> int: ...

    @abstractmethod
    async def queue_length(self, queue: str) -> int: ...

    @abstractmethod
    async def purge(self, queue: str) -> int: ...

    @abstractmethod
    async def register_worker(self, worker_id: str, info: dict) -> None: ...

    @abstractmethod
    async def unregister_worker(self, worker_id: str) -> None: ...

    @abstractmethod
    async def get_workers(self) -> list[dict]: ...
