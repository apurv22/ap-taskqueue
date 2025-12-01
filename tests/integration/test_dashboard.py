"""Tests for the FastAPI monitoring dashboard."""

import pytest
import fakeredis.aioredis
from httpx import AsyncClient, ASGITransport

from taskqueue.app import TaskQueue
from taskqueue.dashboard.api import create_dashboard_app
from taskqueue.message import TaskMessage
from taskqueue.queue.dlq import DeadLetterQueue


@pytest.fixture
def fake_redis():
    return fakeredis.aioredis.FakeRedis()


@pytest.fixture
def tq(fake_redis):
    app = TaskQueue()
    app.configure_from_redis(fake_redis)
    return app


@pytest.fixture
def dashboard(tq):
    return create_dashboard_app(tq)


@pytest.fixture
async def client(dashboard):
    transport = ASGITransport(app=dashboard)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


class TestDashboardQueues:
    async def test_list_queues_empty(self, client):
        resp = await client.get("/queues")
        assert resp.status_code == 200
        assert resp.json() == []

    async def test_list_queues_with_data(self, client, tq):
        msg = TaskMessage(task_name="mod.t", queue="high")
        await tq.broker.enqueue(msg)

        resp = await client.get("/queues")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 1
        assert data[0]["name"] == "high"
        assert data[0]["depth"] == 1

    async def test_get_queue(self, client, tq):
        for i in range(3):
            await tq.broker.enqueue(TaskMessage(task_name="mod.t", queue="q1"))

        resp = await client.get("/queues/q1")
        assert resp.status_code == 200
        assert resp.json()["depth"] == 3

    async def test_purge_queue(self, client, tq):
        for i in range(5):
            await tq.broker.enqueue(TaskMessage(task_name="mod.t", queue="q1"))

        resp = await client.delete("/queues/q1/purge")
        assert resp.status_code == 200
        assert resp.json()["purged"] == 5


class TestDashboardWorkers:
    async def test_list_workers_empty(self, client):
        resp = await client.get("/workers")
        assert resp.status_code == 200
        assert resp.json() == []

    async def test_list_workers(self, client, tq):
        await tq.broker.register_worker("w1", {"hostname": "host1", "concurrency": 4})
        resp = await client.get("/workers")
        assert resp.status_code == 200
        workers = resp.json()
        assert len(workers) == 1
        assert workers[0]["hostname"] == "host1"


class TestDashboardTasks:
    async def test_get_pending_task(self, client):
        resp = await client.get("/tasks/nonexistent-id")
        assert resp.status_code == 200
        assert resp.json()["status"] == "PENDING"

    async def test_get_completed_task(self, client, tq):
        await tq.backend.set_result("task-123", 42, 100)
        resp = await client.get("/tasks/task-123")
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "SUCCESS"
        assert data["result"] == 42


class TestDashboardDLQ:
    async def test_list_dlq_empty(self, client):
        resp = await client.get("/dlq")
        assert resp.status_code == 200
        assert resp.json() == []

    async def test_list_dlq_with_entries(self, client, tq, fake_redis):
        dlq = DeadLetterQueue(fake_redis)
        msg = TaskMessage(task_name="mod.fail", queue="default")
        await tq.broker.enqueue(TaskMessage(task_name="mod.t", queue="default"))  # register queue
        await dlq.push(msg, ValueError("oops"))

        resp = await client.get("/dlq")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 1
        assert data[0]["task_name"] == "mod.fail"
