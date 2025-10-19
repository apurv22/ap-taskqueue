"""Retry policy with exponential backoff and jitter."""

from __future__ import annotations

import random

from taskqueue.exceptions import NoRetryError
from taskqueue.message import TaskMessage


class RetryPolicy:
    def __init__(self, base_delay: float = 1.0, max_delay: float = 600.0):
        self.base_delay = base_delay
        self.max_delay = max_delay

    def get_delay(self, attempt: int) -> float:
        """Exponential backoff with jitter. Delays: ~1s, 2s, 4s, 8s... capped at max_delay."""
        exp = min(self.max_delay, self.base_delay * (2 ** attempt))
        jitter = random.uniform(0, self.base_delay)
        return exp + jitter

    def should_retry(self, message: TaskMessage, exc: Exception) -> bool:
        if message.retries >= message.max_retries:
            return False
        if isinstance(exc, NoRetryError):
            return False
        return True
