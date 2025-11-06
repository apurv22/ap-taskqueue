from taskqueue.backend.base import AbstractResultBackend
from taskqueue.backend.redis_backend import AsyncResult, RedisResultBackend

__all__ = ["AbstractResultBackend", "AsyncResult", "RedisResultBackend"]
