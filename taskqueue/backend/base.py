"""Abstract result backend interface."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any


class AbstractResultBackend(ABC):
    @abstractmethod
    async def connect(self) -> None: ...

    @abstractmethod
    async def close(self) -> None: ...

    @abstractmethod
    async def set_status(self, task_id: str, status: str) -> None: ...

    @abstractmethod
    async def set_result(self, task_id: str, result: Any, runtime_ms: int) -> None: ...

    @abstractmethod
    async def set_failure(self, task_id: str, exc: Exception) -> None: ...

    @abstractmethod
    async def get_result(self, task_id: str) -> dict | None: ...

    @abstractmethod
    async def get_status(self, task_id: str) -> str: ...
