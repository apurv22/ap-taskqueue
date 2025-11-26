"""Shared fixtures using fakeredis — no real Redis needed."""

import pytest
import fakeredis.aioredis

from taskqueue.broker.redis_broker import RedisBroker
from taskqueue.backend.redis_backend import RedisResultBackend


@pytest.fixture
def fake_redis():
    return fakeredis.aioredis.FakeRedis()


@pytest.fixture
def broker(fake_redis):
    return RedisBroker(redis_client=fake_redis)


@pytest.fixture
def backend(fake_redis):
    return RedisResultBackend(redis_client=fake_redis)
