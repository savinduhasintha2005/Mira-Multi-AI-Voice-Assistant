"""Timeouts, retries with jitter, and circuit breakers.

A failing provider degrades ONE stage (an error event), not the whole session.
"""
import asyncio
import logging
import random
import time
from typing import AsyncIterator, Awaitable, Callable, TypeVar

from app.providers.base import CircuitOpenError, ProviderError

log = logging.getLogger("providers.resilience")
T = TypeVar("T")


class CircuitBreaker:
    def __init__(self, name: str, fail_threshold: int = 5, reset_seconds: float = 20.0):
        self.name = name
        self.fail_threshold = fail_threshold
        self.reset_seconds = reset_seconds
        self._failures = 0
        self._opened_at: float | None = None

    def allow(self) -> bool:
        if self._opened_at is None:
            return True
        if time.monotonic() - self._opened_at >= self.reset_seconds:
            return True                      # half-open: let one attempt through
        return False

    def success(self) -> None:
        self._failures = 0
        self._opened_at = None

    def failure(self) -> None:
        self._failures += 1
        if self._failures >= self.fail_threshold:
            self._opened_at = time.monotonic()
            log.warning("circuit opened for %s", self.name)


# Shared across sessions: if the provider is down, stop hammering it.
breakers = {
    "stt": CircuitBreaker("stt"),
    "translation": CircuitBreaker("translation"),
    "tts": CircuitBreaker("tts"),
}


async def _backoff(attempt: int, base_delay: float) -> None:
    await asyncio.sleep(base_delay * (2**attempt) * (0.5 + random.random()))


async def call(
    breaker: CircuitBreaker,
    fn: Callable[[], Awaitable[T]],
    *,
    timeout: float,
    retries: int = 2,
    base_delay: float = 0.2,
) -> T:
    for attempt in range(retries + 1):
        if not breaker.allow():
            raise CircuitOpenError(breaker.name)
        try:
            result = await asyncio.wait_for(fn(), timeout)
            breaker.success()
            return result
        except asyncio.TimeoutError:
            breaker.failure()
            if attempt == retries:
                raise ProviderError(f"{breaker.name} timed out", retryable=True, code="timeout")
        except ProviderError as exc:
            breaker.failure()
            if not exc.retryable or attempt == retries:
                raise
        await _backoff(attempt, base_delay)
    raise AssertionError("unreachable")


async def stream_call(
    breaker: CircuitBreaker,
    factory: Callable[[], AsyncIterator[bytes]],
    *,
    timeout: float,
    retries: int = 2,
    base_delay: float = 0.2,
) -> AsyncIterator[bytes]:
    """Stream chunks. Retries only while NO chunk has been yielded yet (never repeats audio)."""
    for attempt in range(retries + 1):
        if not breaker.allow():
            raise CircuitOpenError(breaker.name)
        got_any = False
        it = factory().__aiter__()
        try:
            while True:
                try:
                    chunk = await asyncio.wait_for(it.__anext__(), timeout)
                except StopAsyncIteration:
                    breaker.success()
                    return
                got_any = True
                yield chunk
        except (asyncio.TimeoutError, ProviderError) as exc:
            breaker.failure()
            retryable = isinstance(exc, asyncio.TimeoutError) or exc.retryable
            if got_any or not retryable or attempt == retries:
                if isinstance(exc, asyncio.TimeoutError):
                    raise ProviderError(f"{breaker.name} timed out", retryable=True, code="timeout")
                raise
        await _backoff(attempt, base_delay)
