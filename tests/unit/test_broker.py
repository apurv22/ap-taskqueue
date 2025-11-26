"""Tests for RedisBroker using fakeredis."""

import pytest
import time

from taskqueue.broker.redis_broker import RedisBroker
from taskqueue.message import TaskMessage



class TestRedisBrokerEnqueueDequeue:
    async def test_enqueue_dequeue_default_priority(self, broker):
        msg = TaskMessage(task_name="mod.task1", args=(1,), queue="default")
        await broker.enqueue(msg)

        result = await broker.dequeue(["default"], timeout=1)
        assert result is not None
        assert result.task_id == msg.task_id
        assert result.args == (1,)

    async def test_dequeue_empty_returns_none(self, broker):
        result = await broker.dequeue(["empty"], timeout=0.1)
        assert result is None

    async def test_fifo_ordering(self, broker):
        msgs = []
        for i in range(3):
            m = TaskMessage(task_name="mod.task", args=(i,), queue="q")
            await broker.enqueue(m)
            msgs.append(m)

        for i in range(3):
            result = await broker.dequeue(["q"], timeout=1)
            assert result.args == (i,)

    async def test_priority_dequeue_before_default(self, broker):
        default_msg = TaskMessage(task_name="mod.default", queue="q", priority=5)
        await broker.enqueue(default_msg)

        priority_msg = TaskMessage(task_name="mod.priority", queue="q", priority=8)
        await broker.enqueue(priority_msg)

        result = await broker.dequeue(["q"], timeout=1)
        assert result.task_name == "mod.priority"

    async def test_priority_ordering(self, broker):
        low = TaskMessage(task_name="mod.low", queue="q", priority=2)
        high = TaskMessage(task_name="mod.high", queue="q", priority=10)
        mid = TaskMessage(task_name="mod.mid", queue="q", priority=6)

        await broker.enqueue(low)
        await broker.enqueue(high)
        await broker.enqueue(mid)

        r1 = await broker.dequeue(["q"], timeout=1)
        r2 = await broker.dequeue(["q"], timeout=1)
        r3 = await broker.dequeue(["q"], timeout=1)

        assert r1.task_name == "mod.high"
        assert r2.task_name == "mod.mid"
        assert r3.task_name == "mod.low"


class TestRedisBrokerScheduled:
    async def test_enqueue_scheduled(self, broker):
        msg = TaskMessage(task_name="mod.sched", queue="q", eta=time.time() - 1)
        await broker.enqueue_scheduled(msg)

        promoted = await broker.promote_scheduled()
        assert promoted == 1

        result = await broker.dequeue(["q"], timeout=1)
        assert result.task_name == "mod.sched"

    async def test_future_scheduled_not_promoted(self, broker):
        msg = TaskMessage(task_name="mod.future", queue="q", eta=time.time() + 3600)
        await broker.enqueue_scheduled(msg)

        promoted = await broker.promote_scheduled()
        assert promoted == 0

    async def test_enqueue_with_eta_auto_schedules(self, broker):
        msg = TaskMessage(task_name="mod.auto", queue="q", eta=time.time() + 3600, priority=5)
        await broker.enqueue(msg)

        # Should not be in the regular queue
        result = await broker.dequeue(["q"], timeout=0.1)
        assert result is None


class TestRedisBrokerQueueOps:
    async def test_queue_length(self, broker):
        for i in range(5):
            await broker.enqueue(TaskMessage(task_name="mod.t", queue="q", args=(i,)))
        assert await broker.queue_length("q") == 5

    async def test_purge(self, broker):
        for i in range(3):
            await broker.enqueue(TaskMessage(task_name="mod.t", queue="q", args=(i,)))
        purged = await broker.purge("q")
        assert purged == 3
        assert await broker.queue_length("q") == 0

    async def test_mixed_priority_queue_length(self, broker):
        await broker.enqueue(TaskMessage(task_name="mod.a", queue="q", priority=5))
        await broker.enqueue(TaskMessage(task_name="mod.b", queue="q", priority=8))
        assert await broker.queue_length("q") == 2


class TestRedisBrokerWorkerRegistration:
    async def test_register_and_get_workers(self, broker):
        await broker.register_worker("w1", {"hostname": "host1", "pid": 1234, "concurrency": 4})
        workers = await broker.get_workers()
        assert len(workers) == 1
        assert workers[0]["hostname"] == "host1"

    async def test_unregister_worker(self, broker):
        await broker.register_worker("w1", {"hostname": "host1"})
        await broker.unregister_worker("w1")
        workers = await broker.get_workers()
        assert len(workers) == 0
