"""Tests for RetryPolicy."""

import pytest

from taskqueue.worker.retry import RetryPolicy
from taskqueue.message import TaskMessage
from taskqueue.exceptions import NoRetryError


class TestRetryPolicyDelay:
    def test_exponential_growth(self):
        policy = RetryPolicy(base_delay=1.0, max_delay=600.0)
        delays = [policy.get_delay(i) for i in range(5)]
        # Base exponential part: 1, 2, 4, 8, 16 (plus jitter 0..1)
        for i in range(1, 5):
            # Each delay's exponential part doubles
            assert delays[i] > delays[i - 1] * 0.9  # allow for jitter variance

    def test_respects_cap(self):
        policy = RetryPolicy(base_delay=1.0, max_delay=10.0)
        delay = policy.get_delay(20)  # 2^20 would be huge
        assert delay <= 10.0 + 1.0  # cap + max jitter

    def test_jitter_bounded(self):
        policy = RetryPolicy(base_delay=2.0, max_delay=600.0)
        for _ in range(100):
            delay = policy.get_delay(0)
            # attempt 0: exp = min(600, 2*1) = 2, jitter in [0, 2)
            assert 2.0 <= delay < 4.0

    def test_first_delay_approximately_base(self):
        policy = RetryPolicy(base_delay=1.0)
        delay = policy.get_delay(0)
        assert 1.0 <= delay < 2.0  # base + jitter(0, base)


class TestRetryPolicyShouldRetry:
    def test_retry_on_normal_exception(self):
        policy = RetryPolicy()
        msg = TaskMessage(task_name="mod.t", retries=0, max_retries=3)
        assert policy.should_retry(msg, ValueError("oops")) is True

    def test_no_retry_when_max_reached(self):
        policy = RetryPolicy()
        msg = TaskMessage(task_name="mod.t", retries=3, max_retries=3)
        assert policy.should_retry(msg, ValueError("oops")) is False

    def test_no_retry_on_no_retry_error(self):
        policy = RetryPolicy()
        msg = TaskMessage(task_name="mod.t", retries=0, max_retries=3)
        assert policy.should_retry(msg, NoRetryError("fatal")) is False

    def test_retry_increments_work(self):
        policy = RetryPolicy()
        msg = TaskMessage(task_name="mod.t", retries=2, max_retries=3)
        assert policy.should_retry(msg, ValueError("oops")) is True
        msg.retries = 3
        assert policy.should_retry(msg, ValueError("oops")) is False
