"""`JsonHttpClient`: timeouts, reintentos, breaker y errores (con MockTransport)."""

import logging
from collections.abc import Callable

import httpx
import pytest
from fakes import FakeClock

from service_requests.config import Settings
from service_requests.integrations.circuit_breaker import CircuitBreaker
from service_requests.integrations.http import JsonHttpClient, create_http_client
from service_requests.services.processing import CircuitOpenError, IntegrationError

ATTEMPTS = 3

Handler = Callable[[httpx.Request], httpx.Response]


class Responder:
    """Handler del MockTransport: devuelve las respuestas en orden y cuenta."""

    def __init__(self, *responses: httpx.Response | Exception) -> None:
        self.responses = list(responses)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        index = min(len(self.requests), len(self.responses)) - 1
        response = self.responses[index]
        if isinstance(response, Exception):
            raise response
        return response


def _client(
    responder: Handler, *, threshold: int = 5, attempts: int = ATTEMPTS
) -> JsonHttpClient:
    http_client = httpx.AsyncClient(
        transport=httpx.MockTransport(responder), base_url="https://api.test"
    )
    breaker = CircuitBreaker(
        "test-api",
        failure_threshold=threshold,
        recovery_seconds=30,
        clock=FakeClock(),
    )
    return JsonHttpClient(
        "test-api", http_client, breaker, attempts=attempts, backoff_seconds=0
    )


async def test_http_retries_5xx_then_succeeds(
    caplog: pytest.LogCaptureFixture,
) -> None:
    responder = Responder(
        httpx.Response(503), httpx.Response(503), httpx.Response(200, json={"a": 1})
    )

    data = await _client(responder).request_json("GET", "/x")

    assert data == {"a": 1}
    assert len(responder.requests) == 3
    retries = [r for r in caplog.records if r.getMessage() == "http_retry"]
    assert [r.__dict__["attempt"] for r in retries] == [1, 2]
    assert retries[0].levelno == logging.WARNING


async def test_http_exhausted_retries_raises_retryable() -> None:
    responder = Responder(httpx.Response(503))

    with pytest.raises(IntegrationError) as exc_info:
        await _client(responder).request_json("GET", "/x")

    assert exc_info.value.retryable is True
    assert exc_info.value.api == "test-api"
    assert len(responder.requests) == ATTEMPTS


async def test_http_429_is_retried() -> None:
    responder = Responder(httpx.Response(429), httpx.Response(200, json=[]))

    assert await _client(responder).request_json("GET", "/x") == []
    assert len(responder.requests) == 2


async def test_http_4xx_not_retried() -> None:
    responder = Responder(httpx.Response(404))

    with pytest.raises(IntegrationError) as exc_info:
        await _client(responder).request_json("GET", "/x")

    assert exc_info.value.retryable is False
    assert len(responder.requests) == 1


async def test_http_timeout_is_retryable() -> None:
    responder = Responder(httpx.ReadTimeout("slow"))

    with pytest.raises(IntegrationError) as exc_info:
        await _client(responder).request_json("GET", "/x")

    assert exc_info.value.retryable is True
    assert "ReadTimeout" in exc_info.value.message
    assert len(responder.requests) == ATTEMPTS


async def test_http_breaker_wraps_whole_call() -> None:
    responder = Responder(httpx.Response(503))
    client = _client(responder, threshold=2)

    for _ in range(2):
        with pytest.raises(IntegrationError):
            await client.request_json("GET", "/x")
    assert len(responder.requests) == 2 * ATTEMPTS

    with pytest.raises(CircuitOpenError):
        await client.request_json("GET", "/x")
    assert len(responder.requests) == 2 * ATTEMPTS


async def test_http_invalid_json_is_permanent() -> None:
    responder = Responder(httpx.Response(200, text="<html>no json</html>"))

    with pytest.raises(IntegrationError) as exc_info:
        await _client(responder).request_json("GET", "/x")

    assert exc_info.value.retryable is False


async def test_http_empty_body_returns_none() -> None:
    responder = Responder(httpx.Response(200))

    assert await _client(responder).request_json("GET", "/x") is None


async def test_http_request_object_requires_object() -> None:
    responder = Responder(httpx.Response(200, json=[1, 2]))

    with pytest.raises(IntegrationError) as exc_info:
        await _client(responder).request_object("GET", "/x")

    assert exc_info.value.retryable is False


async def test_create_http_client_timeouts() -> None:
    settings = Settings(_env_file=None, http_timeout_seconds=7)

    client = create_http_client("https://api.test", settings)
    try:
        assert client.timeout.read == 7
        assert client.timeout.connect is not None
        assert client.timeout.connect <= 2
        assert client.base_url == httpx.URL("https://api.test")
        assert client.headers["User-Agent"] == "solicitudes-api-worker"
    finally:
        await client.aclose()


async def test_network_is_blocked() -> None:
    async with httpx.AsyncClient() as client:
        with pytest.raises(RuntimeError, match="red real bloqueada"):
            await client.get("https://example.com")
