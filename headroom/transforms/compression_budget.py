"""A monotonic deadline shared by compression units within one request."""

from contextvars import ContextVar
from time import perf_counter

compression_deadline: ContextVar[float | None] = ContextVar("compression_deadline", default=None)


def compression_time_remaining() -> float | None:
    deadline = compression_deadline.get()
    return None if deadline is None else max(0.0, deadline - perf_counter())
