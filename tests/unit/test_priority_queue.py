"""Tests for PriorityQueue tier mapping."""

import pytest

from taskqueue.queue.priority import PriorityQueue, PriorityLevel, TIER_MAP
from taskqueue.message import TaskMessage



class TestPriorityQueue:
    async def test_tier_mapping(self, broker):
        pq = PriorityQueue(broker)
        msg = TaskMessage(task_name="mod.t", queue="q")

        await pq.enqueue(msg, tier="high")
        assert msg.priority == PriorityLevel.HIGH

    async def test_invalid_tier_raises(self, broker):
        pq = PriorityQueue(broker)
        msg = TaskMessage(task_name="mod.t", queue="q")

        with pytest.raises(ValueError, match="Unknown priority tier"):
            await pq.enqueue(msg, tier="ultra")

    async def test_high_dequeued_before_low(self, broker):
        pq = PriorityQueue(broker)

        low_msg = TaskMessage(task_name="mod.low", queue="q")
        await pq.enqueue(low_msg, tier="low")

        high_msg = TaskMessage(task_name="mod.high", queue="q")
        await pq.enqueue(high_msg, tier="high")

        result = await pq.dequeue(["q"], timeout=1)
        assert result.task_name == "mod.high"

    async def test_all_tiers(self):
        assert TIER_MAP["high"] == 8
        assert TIER_MAP["normal"] == 5
        assert TIER_MAP["low"] == 2

    async def test_case_insensitive_tier(self, broker):
        pq = PriorityQueue(broker)
        msg = TaskMessage(task_name="mod.t", queue="q")
        await pq.enqueue(msg, tier="HIGH")
        assert msg.priority == PriorityLevel.HIGH
