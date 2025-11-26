"""Tests for TaskMessage serialization/deserialization."""

import pytest

from taskqueue.message import TaskMessage


class TestTaskMessageSerialization:
    def test_round_trip_basic(self):
        msg = TaskMessage(
            task_name="mymod.my_func",
            args=(1, "hello", 3.14),
            kwargs={"key": "value"},
            queue="default",
            priority=5,
        )
        data = msg.serialize()
        restored = TaskMessage.deserialize(data)

        assert restored.task_id == msg.task_id
        assert restored.task_name == "mymod.my_func"
        assert restored.args == (1, "hello", 3.14)
        assert restored.kwargs == {"key": "value"}
        assert restored.queue == "default"
        assert restored.priority == 5
        assert restored.retries == 0
        assert restored.max_retries == 3

    def test_round_trip_empty_args(self):
        msg = TaskMessage(task_name="mymod.noop", args=(), kwargs={})
        restored = TaskMessage.deserialize(msg.serialize())
        assert restored.args == ()
        assert restored.kwargs == {}

    def test_round_trip_with_eta(self):
        msg = TaskMessage(task_name="mymod.scheduled", eta=1700000000.0)
        restored = TaskMessage.deserialize(msg.serialize())
        assert restored.eta == 1700000000.0

    def test_round_trip_none_eta(self):
        msg = TaskMessage(task_name="mymod.immediate")
        restored = TaskMessage.deserialize(msg.serialize())
        assert restored.eta is None

    def test_round_trip_with_headers(self):
        msg = TaskMessage(
            task_name="mymod.chained",
            headers={"chain": [{"task_name": "mymod.next", "args": [1], "kwargs": {}}]},
        )
        restored = TaskMessage.deserialize(msg.serialize())
        assert restored.headers["chain"][0]["task_name"] == "mymod.next"

    def test_round_trip_with_time_limit(self):
        msg = TaskMessage(task_name="mymod.limited", time_limit=30.0)
        restored = TaskMessage.deserialize(msg.serialize())
        assert restored.time_limit == 30.0

    def test_unique_task_ids(self):
        msg1 = TaskMessage(task_name="mymod.a")
        msg2 = TaskMessage(task_name="mymod.b")
        assert msg1.task_id != msg2.task_id

    def test_priority_range(self):
        for p in range(11):
            msg = TaskMessage(task_name="mymod.t", priority=p)
            restored = TaskMessage.deserialize(msg.serialize())
            assert restored.priority == p

    def test_nested_kwargs(self):
        msg = TaskMessage(
            task_name="mymod.nested",
            kwargs={"config": {"retries": 3, "tags": ["a", "b"]}},
        )
        restored = TaskMessage.deserialize(msg.serialize())
        assert restored.kwargs["config"]["tags"] == ["a", "b"]
