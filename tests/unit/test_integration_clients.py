"""Clientes de JSONPlaceholder, httpbin y la API interna: rutas, métodos y cuerpos."""

import json

import httpx
import pytest
from fakes import FakeClock, make_service_request

from service_requests.integrations.circuit_breaker import CircuitBreaker
from service_requests.integrations.external import HttpbinClient, JsonPlaceholderClient
from service_requests.integrations.http import JsonHttpClient
from service_requests.integrations.internal import InternalApiClient
from service_requests.services.processing import IntegrationError


class Recorder:
    def __init__(self, response: httpx.Response) -> None:
        self.response = response
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self.response


def _build[C: JsonHttpClient](client_class: type[C], recorder: Recorder) -> C:
    http_client = httpx.AsyncClient(
        transport=httpx.MockTransport(recorder), base_url="https://api.test"
    )
    breaker = CircuitBreaker(
        "api", failure_threshold=5, recovery_seconds=30, clock=FakeClock()
    )
    return client_class("api", http_client, breaker, attempts=2, backoff_seconds=0)


async def test_jsonplaceholder_paths() -> None:
    recorder = Recorder(httpx.Response(200, json={"id": 3}))
    client = _build(JsonPlaceholderClient, recorder)

    assert await client.get_post(3) == {"id": 3}
    assert await client.get_user(7) == {"id": 3}

    assert [(r.method, r.url.path) for r in recorder.requests] == [
        ("GET", "/posts/3"),
        ("GET", "/users/7"),
    ]


async def test_httpbin_paths() -> None:
    recorder = Recorder(httpx.Response(200))
    client = _build(HttpbinClient, recorder)

    await client.status(204)
    await client.delay(2)

    assert [r.url.path for r in recorder.requests] == ["/status/204", "/delay/2"]


async def test_httpbin_status_503_is_retryable() -> None:
    recorder = Recorder(httpx.Response(503))
    client = _build(HttpbinClient, recorder)

    with pytest.raises(IntegrationError) as exc_info:
        await client.status(503)

    assert exc_info.value.retryable is True
    assert len(recorder.requests) == 2


async def test_internal_api_request() -> None:
    recorder = Recorder(httpx.Response(200, json={"accepted": True}))
    client = _build(InternalApiClient, recorder)
    service_request = make_service_request(payload={"reference_id": 3})

    assert await client.process(service_request) == {"accepted": True}

    [request] = recorder.requests
    assert (request.method, request.url.path) == ("POST", "/internal/process")
    assert json.loads(request.content) == {
        "service_request_id": str(service_request.id),
        "type_code": "DOCUMENT_PROCESSING",
        "payload": {"reference_id": 3},
    }
