"""Circuit breaker: estados CLOSED → OPEN → HALF_OPEN con un reloj falso."""

import asyncio

import pytest
from fakes import FakeClock

from service_requests.integrations.circuit_breaker import CircuitBreaker, CircuitState
from service_requests.services.processing import CircuitOpenError, IntegrationError

THRESHOLD = 3
RECOVERY = 30.0


def _breaker(clock: FakeClock) -> CircuitBreaker:
    return CircuitBreaker(
        "httpbin",
        failure_threshold=THRESHOLD,
        recovery_seconds=RECOVERY,
        clock=clock,
    )


class Operation:
    """Operación que cuenta llamadas y falla (transitorio) mientras `fail` sea True."""

    def __init__(self, *, fail: bool, retryable: bool = True) -> None:
        self.fail = fail
        self.retryable = retryable
        self.calls = 0

    async def __call__(self) -> str:
        self.calls += 1
        if self.fail:
            raise IntegrationError("httpbin", "HTTP 503", retryable=self.retryable)
        return "ok"


async def _fail_times(breaker: CircuitBreaker, times: int) -> None:
    for _ in range(times):
        with pytest.raises(IntegrationError):
            await breaker.call(Operation(fail=True))


async def test_breaker_opens_after_threshold() -> None:
    breaker = _breaker(FakeClock())

    await _fail_times(breaker, THRESHOLD)

    assert breaker.state == CircuitState.OPEN
    operation = Operation(fail=False)
    with pytest.raises(CircuitOpenError):
        await breaker.call(operation)
    assert operation.calls == 0


async def test_breaker_half_open_success_closes() -> None:
    clock = FakeClock()
    breaker = _breaker(clock)
    await _fail_times(breaker, THRESHOLD)

    clock.advance(RECOVERY)

    assert await breaker.call(Operation(fail=False)) == "ok"
    assert breaker.state == CircuitState.CLOSED


async def test_breaker_half_open_failure_reopens() -> None:
    clock = FakeClock()
    breaker = _breaker(clock)
    await _fail_times(breaker, THRESHOLD)
    clock.advance(RECOVERY)

    with pytest.raises(IntegrationError):
        await breaker.call(Operation(fail=True))

    assert breaker.state == CircuitState.OPEN
    # Vuelve a contar el tiempo de recuperación desde el fallo de la prueba.
    with pytest.raises(CircuitOpenError):
        await breaker.call(Operation(fail=False))


async def test_breaker_single_probe_in_half_open() -> None:
    clock = FakeClock()
    breaker = _breaker(clock)
    await _fail_times(breaker, THRESHOLD)
    clock.advance(RECOVERY)
    release = asyncio.Event()

    async def slow_probe() -> str:
        await release.wait()
        return "ok"

    probe = asyncio.create_task(breaker.call(slow_probe))
    await asyncio.sleep(0)  # la prueba arranca y queda esperando
    assert breaker.state == CircuitState.HALF_OPEN

    other = Operation(fail=False)
    with pytest.raises(CircuitOpenError):
        await breaker.call(other)
    assert other.calls == 0

    release.set()
    assert await probe == "ok"
    assert breaker.state == CircuitState.CLOSED


async def test_breaker_non_retryable_counts_as_success() -> None:
    breaker = _breaker(FakeClock())

    await _fail_times(breaker, THRESHOLD - 1)
    with pytest.raises(IntegrationError):
        await breaker.call(Operation(fail=True, retryable=False))  # un 404
    await _fail_times(breaker, THRESHOLD - 1)

    assert breaker.state == CircuitState.CLOSED
