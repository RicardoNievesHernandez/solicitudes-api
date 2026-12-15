"""API interna simulada con `ASGITransport`, y el cliente interno contra ella."""

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
import pytest
from fakes import FakeClock, make_service_request

from mock_internal_api.main import MockSettings, create_app
from service_requests.integrations.circuit_breaker import CircuitBreaker
from service_requests.integrations.internal import InternalApiClient


@asynccontextmanager
async def _mock_client(
    *, fail_first_n: int = 0, error_rate: float = 0.0, error_status: int = 503
) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(
        MockSettings(
            latency_ms=0,
            fail_first_n=fail_first_n,
            error_rate=error_rate,
            error_status=error_status,
        )
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://mock"
    ) as client:
        yield client


def _body() -> dict[str, object]:
    return {
        "service_request_id": str(uuid.uuid4()),
        "type_code": "DOCUMENT_PROCESSING",
        "payload": {"reference_id": 1},
    }


async def test_mock_health() -> None:
    async with _mock_client() as client:
        response = await client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_mock_process_ok() -> None:
    body = _body()
    async with _mock_client() as client:
        response = await client.post("/internal/process", json=body)

    assert response.status_code == 200
    data = response.json()
    assert data["service_request_id"] == body["service_request_id"]
    assert data["type_code"] == "DOCUMENT_PROCESSING"
    assert data["accepted"] is True
    assert "processed_at" in data


async def test_mock_fail_first_n() -> None:
    async with _mock_client(fail_first_n=2) as client:
        codes = [
            (await client.post("/internal/process", json=_body())).status_code
            for _ in range(3)
        ]

    assert codes == [503, 503, 200]


@pytest.mark.parametrize(("error_rate", "expected"), [(0, 200), (1, 502)])
async def test_mock_error_rate(error_rate: float, expected: int) -> None:
    async with _mock_client(error_rate=error_rate, error_status=502) as client:
        codes = {
            (await client.post("/internal/process", json=_body())).status_code
            for _ in range(5)
        }

    assert codes == {expected}


async def test_mock_error_is_problem_json() -> None:
    async with _mock_client(error_rate=1) as client:
        response = await client.post("/internal/process", json=_body())

    assert response.headers["content-type"] == "application/problem+json"
    assert response.json()["status"] == 503


async def test_internal_client_recovers_with_tenacity() -> None:
    app = create_app(MockSettings(latency_ms=0, fail_first_n=2))
    http_client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://mock"
    )
    breaker = CircuitBreaker(
        "internal", failure_threshold=5, recovery_seconds=30, clock=FakeClock()
    )
    client = InternalApiClient(
        "internal", http_client, breaker, attempts=3, backoff_seconds=0
    )
    try:
        result = await client.process(make_service_request())
    finally:
        await http_client.aclose()

    assert result["accepted"] is True
    assert app.state.requests == 3
