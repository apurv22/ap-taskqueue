"""Tests for Task decorator, Signature, and Chain."""

import pytest
import fakeredis.aioredis

from taskqueue.app import TaskQueue
from taskqueue.task import Task, Signature, Chain
from taskqueue.message import TaskMessage


@pytest.fixture
def tq():
    fake_redis = fakeredis.aioredis.FakeRedis()
    app = TaskQueue()
    app.configure_from_redis(fake_redis)
    return app


class TestTaskDecorator:
    def test_decorator_returns_task(self, tq):
        @tq.task()
        def my_func(x):
            return x * 2

        assert isinstance(my_func, Task)

    def test_direct_call_works(self, tq):
        @tq.task()
        def add(a, b):
            return a + b

        assert add(2, 3) == 5

    def test_task_name_auto_generated(self, tq):
        @tq.task()
        def some_task():
            pass

        assert "some_task" in some_task.name

    def test_task_registered_in_app(self, tq):
        @tq.task()
        def registered():
            pass

        assert registered.name in tq._tasks

    def test_task_options(self, tq):
        @tq.task(queue="high", max_retries=5, time_limit=30.0)
        def custom():
            pass

        assert custom.queue == "high"
        assert custom.max_retries == 5
        assert custom.time_limit == 30.0

    def test_preserves_function_name(self, tq):
        @tq.task()
        def my_func():
            pass

        assert my_func.__name__ == "my_func"

    def test_async_direct_call(self, tq):
        @tq.task()
        async def async_task(x):
            return x + 1

        # Returns a coroutine when called directly
        import asyncio
        result = asyncio.run(async_task(5))
        assert result == 6


class TestTaskEnqueue:
    async def test_delay_enqueues(self, tq):
        @tq.task()
        def work(x):
            return x

        result = work.delay(42)
        assert result.task_id is not None

        # Verify message is in the broker
        msg = await tq.broker.dequeue(["default"], timeout=1)
        assert msg is not None
        assert msg.args == (42,)

    async def test_apply_async_with_options(self, tq):
        @tq.task()
        def work(x):
            return x

        result = work.apply_async(args=(10,), priority=8, queue="high")
        assert result.task_id is not None

        msg = await tq.broker.dequeue(["high"], timeout=1)
        assert msg is not None
        assert msg.priority == 8
        assert msg.args == (10,)

    async def test_apply_async_with_countdown(self, tq):
        @tq.task()
        def work():
            pass

        result = work.apply_async(countdown=60)
        assert result.task_id is not None
        # Message should be in scheduled set, not regular queue
        msg = await tq.broker.dequeue(["default"], timeout=1)
        assert msg is None  # not in regular queue


class TestSignature:
    def test_create_signature(self, tq):
        @tq.task()
        def work(x):
            return x

        sig = work.s(42)
        assert isinstance(sig, Signature)
        assert sig.args == (42,)

    def test_signature_to_dict(self, tq):
        @tq.task()
        def work(x):
            return x

        sig = work.s(42, key="val")
        d = sig.to_dict()
        assert d["task_name"] == work.name
        assert d["args"] == [42]
        assert d["kwargs"] == {"key": "val"}

    def test_signature_from_dict(self, tq):
        @tq.task()
        def work(x):
            return x

        sig = work.s(42)
        d = sig.to_dict()
        restored = Signature.from_dict(d, tq)
        assert restored.args == (42,)
        assert restored.task.name == work.name


class TestChain:
    def test_pipe_creates_chain(self, tq):
        @tq.task()
        def step1(x):
            return x

        @tq.task()
        def step2(x):
            return x

        chain = step1.s(1) | step2.s()
        assert isinstance(chain, Chain)
        assert len(chain.steps) == 2

    def test_chain_append(self, tq):
        @tq.task()
        def s1(x): return x

        @tq.task()
        def s2(x): return x

        @tq.task()
        def s3(x): return x

        chain = s1.s(1) | s2.s() | s3.s()
        assert len(chain.steps) == 3

    async def test_chain_delay_enqueues_first(self, tq):
        @tq.task()
        def s1(x):
            return x

        @tq.task()
        def s2(x):
            return x

        chain = s1.s(10) | s2.s()
        result = chain.delay()
        assert result.task_id is not None

        msg = await tq.broker.dequeue(["default"], timeout=1)
        assert msg is not None
        assert msg.args == (10,)
        assert "chain" in msg.headers
        assert len(msg.headers["chain"]) == 1
        assert msg.headers["chain"][0]["task_name"] == s2.name
