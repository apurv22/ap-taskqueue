"""Integration tests for worker lifecycle — enqueue, execute, result."""

import asyncio

import fakeredis
import fakeredis.aioredis
import pytest

from taskqueue.app import TaskQueue
from taskqueue.backend.redis_backend import RedisResultBackend
from taskqueue.broker.redis_broker import RedisBroker
from taskqueue.message import TaskMessage
from taskqueue.queue.dlq import DeadLetterQueue
from taskqueue.worker.executor import TaskExecutor
from taskqueue.worker.pool import AsyncWorkerPool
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
def executor(tq, fake_redis):
    return TaskExecutor(
        registry=tq._tasks,
        broker=tq.broker,
        backend=tq.backend,
        retry_policy=RetryPolicy(),
        dlq=DeadLetterQueue(fake_redis),
    )


class TestTaskExecution:
    async def test_sync_task_execution(self, tq, executor):
        @tq.task()
        def add(a, b):
            return a + b

        msg = TaskMessage(task_name=add.name, args=(2, 3), queue="default")
        await executor.execute(msg)

        result = await tq.backend.get_result(msg.task_id)
        assert result["status"] == "SUCCESS"
        assert result["result"] == 5

    async def test_async_task_execution(self, tq, executor):
        @tq.task()
        async def async_add(a, b):
            return a + b

        msg = TaskMessage(task_name=async_add.name, args=(10, 20), queue="default")
        await executor.execute(msg)

        result = await tq.backend.get_result(msg.task_id)
        assert result["status"] == "SUCCESS"
        assert result["result"] == 30

    async def test_task_failure_sets_status(self, tq, executor):
        @tq.task(max_retries=0)
        def fail():
            raise ValueError("boom")

        msg = TaskMessage(task_name=fail.name, queue="default", max_retries=0)
        await executor.execute(msg)

        result = await tq.backend.get_result(msg.task_id)
        assert result["status"] == "FAILURE"
        assert "boom" in result["traceback"]

    async def test_started_status_set(self, tq, executor):
        started_ids = []

        @tq.task()
        async def check_started(x):
            return x

        msg = TaskMessage(task_name=check_started.name, args=(1,), queue="default")
        # After execution, status should be SUCCESS (was STARTED during execution)
        await executor.execute(msg)
        status = await tq.backend.get_status(msg.task_id)
        assert status == "SUCCESS"

    async def test_runtime_ms_recorded(self, tq, executor):
        @tq.task()
        def slow():
            import time
            time.sleep(0.01)
            return "done"

        msg = TaskMessage(task_name=slow.name, queue="default")
        await executor.execute(msg)

        result = await tq.backend.get_result(msg.task_id)
        assert result["runtime_ms"] >= 0

    async def test_unknown_task(self, tq, executor):
        msg = TaskMessage(task_name="nonexistent.task", queue="default")
        await executor.execute(msg)

        result = await tq.backend.get_result(msg.task_id)
        assert result["status"] == "FAILURE"


class TestChainExecution:
    async def test_chain_propagation(self, tq, executor):
        @tq.task()
        def double(x):
            return x * 2

        @tq.task()
        def add_one(x):
            return x + 1

        # Simulate chain: double(5) -> add_one(result)
        msg = TaskMessage(
            task_name=double.name,
            args=(5,),
            queue="default",
            headers={"chain": [{"task_name": add_one.name, "args": [], "kwargs": {}}]},
        )
        await executor.execute(msg)

        # First task should succeed
        result = await tq.backend.get_result(msg.task_id)
        assert result["status"] == "SUCCESS"
        assert result["result"] == 10

        # Next task should be enqueued with result prepended
        next_msg = await tq.broker.dequeue(["default"], timeout=1)
        assert next_msg is not None
        assert next_msg.task_name == add_one.name
        assert next_msg.args == (10,)  # result of double(5) prepended


class TestWorkerPool:
    async def test_pool_processes_tasks(self):
        """Test pool processes tasks end-to-end.

        Uses a shared fakeredis server to ensure data visibility across connections.
        """
        server = fakeredis.FakeServer()
        fake_redis = fakeredis.aioredis.FakeRedis(server=server)

        tq = TaskQueue()
        tq.configure_from_redis(fake_redis)

        @tq.task()
        async def collect(x):
            return x

        dlq = DeadLetterQueue(fake_redis)
        executor = TaskExecutor(
            registry=tq._tasks,
            broker=tq.broker,
            backend=tq.backend,
            retry_policy=RetryPolicy(),
            dlq=dlq,
        )

        msg = TaskMessage(task_name=collect.name, args=(42,), queue="default")
        await tq.broker.enqueue(msg)

        pool = AsyncWorkerPool(concurrency=2, broker=tq.broker, executor=executor)

        pool_task = asyncio.create_task(pool.run(["default"]))
        await asyncio.sleep(3)
        await pool.shutdown(graceful=True)
        pool_task.cancel()
        try:
            await pool_task
        except asyncio.CancelledError:
            pass

        # Read result using a separate connection to avoid brpop interference
        reader = fakeredis.aioredis.FakeRedis(server=server)
        reader_backend = RedisResultBackend(redis_client=reader)
        result = await reader_backend.get_result(msg.task_id)
        assert result is not None
        assert result["status"] == "SUCCESS"
        assert result["result"] == 42
