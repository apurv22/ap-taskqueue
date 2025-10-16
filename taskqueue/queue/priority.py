"""Priority queue with named tiers."""

from __future__ import annotations

from taskqueue.broker.base import AbstractBroker
from taskqueue.message import TaskMessage


class PriorityLevel:
    HIGH = 8
    NORMAL = 5
    LOW = 2


TIER_MAP: dict[str, int] = {
    "high": PriorityLevel.HIGH,
    "normal": PriorityLevel.NORMAL,
    "low": PriorityLevel.LOW,
}


class PriorityQueue:
    """Thin wrapper mapping named priority tiers to integer priorities."""

    def __init__(self, broker: AbstractBroker):
        self._broker = broker

    async def enqueue(self, message: TaskMessage, tier: str = "normal") -> None:
        tier_lower = tier.lower()
        if tier_lower in TIER_MAP:
            message.priority = TIER_MAP[tier_lower]
        else:
            raise ValueError(f"Unknown priority tier: {tier}. Use: {list(TIER_MAP.keys())}")
        await self._broker.enqueue(message)

    async def dequeue(self, queues: list[str], timeout: float = 5.0) -> TaskMessage | None:
        return await self._broker.dequeue(queues, timeout=timeout)
