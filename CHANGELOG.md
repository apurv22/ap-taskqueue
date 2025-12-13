# Changelog

## 0.1.0 (2026-03-25)

### Added

- `@task` decorator for registering distributed tasks
- Redis-backed broker with LIST + ZSET queues
- Priority queue support (high/normal/low tiers + numeric 0-10)
- Async worker pool with configurable concurrency
- Retry with exponential backoff and jitter
- Dead letter queue (DLQ) with re-queue support
- Redis result backend with TTL management
- `AsyncResult` for checking task status and results
- Task chaining via Signatures (`task1.s(x) | task2.s()`)
- FastAPI monitoring dashboard
- Click CLI (`taskqueue worker | inspect | purge | retry-dlq`)
- SIGTERM graceful shutdown with `asyncio.shield()`
- Full test suite using fakeredis (no real Redis needed)
