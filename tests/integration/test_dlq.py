"""Integration tests for dead letter queue."""

import pytest
import fakeredis.aioredis

from taskqueue.app import TaskQueue
from taskqueue.exceptions import NoRetryError
from taskqueue.message import TaskMessage
from taskqueue.queue.dlq import DeadLetterQueue
from taskqueue.worker.executor import TaskExecutor
from taskqueue.worker.retry import RetryPolicy


@pytest.fixture
def fake_redis():
    return fakeredis.aioredis.FakeRedis()


@pytest.fixture
def tq(fake_redis):
    app = TaskQueue()
    app.configure_from_redis(fake_redis)
    return app


@pytest.fixture
def dlq(fake_redis):
    return DeadLetterQueue(fake_redis)


@pytest.fixture
def executor(tq, fake_redis, dlq):
    return TaskExecutor(
        registry=tq._tasks,
        broker=tq.broker,
        backend=tq.backend,
        retry_policy=RetryPolicy(),
        dlq=dlq,
    )


class TestDLQBasic:
    async def test_push_and_pop(self, dlq):
        msg = TaskMessage(task_name="mod.fail", queue="default")
        await dlq.push(msg, ValueError("test error"))

        popped = await dlq.pop("default")
        assert popped is not None
        assert popped.task_name == "mod.fail"
        assert popped.retries == 0  # reset on pop

    async def test_list_entries(self, dlq):
        msg = TaskMessage(task_name="mod.fail", queue="default")
        await dlq.push(msg, ValueError("err"))

        entries = await dlq.list("default")
        assert len(entries) == 1
        assert entries[0]["task_name"] == "mod.fail"
        assert entries[0]["failure_reason"] == "err"

    async def test_length(self, dlq):
        for i in range(3):
            msg = TaskMessage(task_name=f"mod.fail{i}", queue="q")
            await dlq.push(msg, ValueError("err"))

        assert await dlq.length("q") == 3

    async def test_retry_all(self, dlq, fake_redis):
        from taskqueue.broker.redis_broker import RedisBroker

        broker = RedisBroker(redis_client=fake_redis)

        for i in range(2):
            msg = TaskMessage(task_name=f"mod.t{i}", queue="q")
            await dlq.push(msg, ValueError("err"))

        count = await dlq.retry_all("q", broker)
        assert count == 2
        assert await dlq.length("q") == 0
        assert await broker.queue_length("q") == 2


class TestDLQWithExecutor:
    async def test_max_retries_lands_in_dlq(self, tq, executor, dlq):
        @tq.task(max_retries=2)
        def always_fail():
            raise ValueError("always fails")

        # Simulate a task that has already been retried max_retries times
        msg = TaskMessage(
            task_name=always_fail.name,
            queue="default",
            retries=2,
            max_retries=2,
        )
        await executor.execute(msg)

        # Should be in DLQ
        assert await dlq.length("default") == 1
        result = await tq.backend.get_result(msg.task_id)
        assert result["status"] == "FAILURE"

    async def test_no_retry_error_goes_to_dlq(self, tq, executor, dlq):
        @tq.task(max_retries=5)
        def fatal():
            raise NoRetryError("do not retry this")

        msg = TaskMessage(
            task_name=fatal.name,
            queue="default",
            retries=0,
            max_retries=5,
        )
        await executor.execute(msg)

        assert await dlq.length("default") == 1

    async def test_retryable_error_schedules_retry(self, tq, executor, dlq):
        @tq.task(max_retries=3)
        def sometimes_fail():
            raise ValueError("temporary")

        msg = TaskMessage(
            task_name=sometimes_fail.name,
            queue="default",
            retries=0,
            max_retries=3,
        )
        await executor.execute(msg)

        # Should NOT be in DLQ (should be scheduled for retry)
        assert await dlq.length("default") == 0

        # Should be in scheduled set
        # The message was scheduled with an ETA, so it's in the scheduled ZSET
        status = await tq.backend.get_status(msg.task_id)
        # Status should still be STARTED (not FAILURE)
        assert status == "STARTED"
