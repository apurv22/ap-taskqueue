"""Exception classes for taskqueue."""


class TaskError(Exception):
    """Base exception for task queue errors."""


class RetryError(TaskError):
    """Raised to explicitly trigger a task retry."""


class MaxRetriesExceeded(TaskError):
    """Raised when a task has exceeded its maximum retry count."""


class NoRetryError(TaskError):
    """Raised to indicate a task should NOT be retried."""
