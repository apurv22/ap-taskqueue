"""TaskMessage dataclass with msgpack serialization."""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field

import msgpack


@dataclass
class TaskMessage:
    task_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    task_name: str = ""
    args: tuple = ()
    kwargs: dict = field(default_factory=dict)
    queue: str = "default"
    priority: int = 5
    retries: int = 0
    max_retries: int = 3
    eta: float | None = None
    time_limit: float | None = None
    created_at: float = field(default_factory=time.time)
    headers: dict = field(default_factory=dict)

    def serialize(self) -> bytes:
        data = {
            "task_id": self.task_id,
            "task_name": self.task_name,
            "args": list(self.args),
            "kwargs": self.kwargs,
            "queue": self.queue,
            "priority": self.priority,
            "retries": self.retries,
            "max_retries": self.max_retries,
            "eta": self.eta,
            "time_limit": self.time_limit,
            "created_at": self.created_at,
            "headers": self.headers,
        }
        return msgpack.packb(data, use_bin_type=True)

    @classmethod
    def deserialize(cls, data: bytes) -> TaskMessage:
        raw = msgpack.unpackb(data, raw=False)
        return cls(
            task_id=raw["task_id"],
            task_name=raw["task_name"],
            args=tuple(raw["args"]),
            kwargs=raw["kwargs"],
            queue=raw["queue"],
            priority=raw["priority"],
            retries=raw["retries"],
            max_retries=raw["max_retries"],
            eta=raw["eta"],
            time_limit=raw["time_limit"],
            created_at=raw["created_at"],
            headers=raw["headers"],
        )
