import asyncio

import pytest

from app.providers import languages
from app.providers.base import CircuitOpenError, ProviderError
from app.providers.resilience import CircuitBreaker, call, stream_call


def test_pick_direction():
    assert languages.pick_direction("en-US", "en", "si") == ("en", "si")
    assert languages.pick_direction("si-LK", "en", "si") == ("si", "en")   # speaker used the target language
    assert languages.pick_direction(None, "en", "si") == ("en", "si")
    assert languages.pick_direction("ta-LK", "en", "si") == ("en", "si")   # unknown third language -> normal direction


def test_locale_and_voice():
    assert languages.locale("si") == "si-LK"
    assert languages.base("en-US") == "en"
    assert languages.voice("ta").startswith("ta-LK")
    with pytest.raises(ValueError):
        languages.voice("xx")


async def test_call_retries_then_succeeds():
    attempts = {"n": 0}

    async def flaky():
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise ProviderError("busy", retryable=True)
        return "ok"

    b = CircuitBreaker("t")
    assert await call(b, flaky, timeout=1, retries=2, base_delay=0.001) == "ok"
    assert attempts["n"] == 3


async def test_call_does_not_retry_permanent_errors():
    attempts = {"n": 0}

    async def bad():
        attempts["n"] += 1
        raise ProviderError("bad key", retryable=False)

    with pytest.raises(ProviderError):
        await call(CircuitBreaker("t"), bad, timeout=1, retries=3, base_delay=0.001)
    assert attempts["n"] == 1


async def test_call_timeout_becomes_provider_error():
    async def slow():
        await asyncio.sleep(1)

    with pytest.raises(ProviderError) as ei:
        await call(CircuitBreaker("t"), slow, timeout=0.01, retries=1, base_delay=0.001)
    assert ei.value.code == "timeout"


async def test_circuit_opens_and_blocks_calls():
    b = CircuitBreaker("t", fail_threshold=2, reset_seconds=60)

    async def bad():
        raise ProviderError("x", retryable=False)

    for _ in range(2):
        with pytest.raises(ProviderError):
            await call(b, bad, timeout=1, retries=0)
    with pytest.raises(CircuitOpenError):
        await call(b, bad, timeout=1, retries=0)


async def test_stream_call_retries_only_before_first_chunk():
    state = {"n": 0}

    async def factory_ok_after_failure():
        state["n"] += 1
        if state["n"] == 1:
            raise ProviderError("busy", retryable=True)
        yield b"a"
        yield b"b"

    out = [c async for c in stream_call(CircuitBreaker("t"), factory_ok_after_failure, timeout=1, retries=2, base_delay=0.001)]
    assert out == [b"a", b"b"] and state["n"] == 2

    async def fails_midway():
        yield b"a"
        raise ProviderError("dropped", retryable=True)

    got = []
    with pytest.raises(ProviderError):
        async for c in stream_call(CircuitBreaker("t"), fails_midway, timeout=1, retries=2, base_delay=0.001):
            got.append(c)
    assert got == [b"a"]            # never repeats audio that was already delivered
