"""FastAPI monitoring dashboard."""

from __future__ import annotations

import json
from typing import Any

from fastapi import FastAPI, HTTPException

from taskqueue.app import TaskQueue
from taskqueue.queue.dlq import DeadLetterQueue


def create_dashboard_app(tq: TaskQueue) -> FastAPI:
    app = FastAPI(title="ap-taskqueue Dashboard", version="0.1.0")
    dlq = DeadLetterQueue(tq.broker.redis)

    @app.get("/queues")
    async def list_queues() -> list[dict]:
        queue_names = await _get_known_queues(tq)
        queues = []
        for name in queue_names:
            depth = await tq.broker.queue_length(name)
            queues.append({
                "name": name,
                "depth": depth,
            })
        return queues

    @app.get("/queues/{name}")
    async def get_queue(name: str) -> dict:
        depth = await tq.broker.queue_length(name)
        return {
            "name": name,
            "depth": depth,
        }

    @app.get("/workers")
    async def list_workers() -> list[dict]:
        return await tq.broker.get_workers()

    @app.get("/tasks/{task_id}")
    async def get_task(task_id: str) -> dict:
        result = await tq.backend.get_result(task_id)
        if result is None:
            return {"task_id": task_id, "status": "PENDING"}
        return {"task_id": task_id, **result}

    @app.get("/dlq")
    async def list_dlq() -> list[dict]:
        queue_names = await _get_known_queues(tq)
        all_entries: list[dict] = []
        for name in queue_names:
            entries = await dlq.list(name)
            all_entries.extend(entries)
        return all_entries

    @app.post("/dlq/{task_id}/retry")
    async def retry_dlq_task(task_id: str) -> dict:
        queue_names = await _get_known_queues(tq)
        for name in queue_names:
            entries = await dlq.list(name, limit=1000)
            for entry in entries:
                if entry["task_id"] == task_id:
                    msg = await dlq.pop(name)
                    if msg:
                        await tq.broker.enqueue(msg)
                        return {"status": "requeued", "task_id": task_id}
        raise HTTPException(status_code=404, detail="Task not found in DLQ")

    @app.delete("/queues/{name}/purge")
    async def purge_queue(name: str) -> dict:
        count = await tq.broker.purge(name)
        return {"purged": count, "queue": name}

    return app


async def _get_known_queues(tq: TaskQueue) -> list[str]:
    """Get known queue names from Redis."""
    raw = await tq.broker.redis.smembers(f"{tq.broker.PREFIX}:queues")
    return [q.decode() if isinstance(q, bytes) else q for q in raw]
