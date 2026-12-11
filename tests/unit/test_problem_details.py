"""Pruebas de los manejadores de errores en formato Problem Details (RFC 9457)."""

import uuid
from collections.abc import AsyncIterator

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from service_requests.api.errors import register_exception_handlers
from service_requests.domain.errors import (
    DomainError,
    InvalidStatusTransition,
    RequestTypeNotAvailable,
    ServiceRequestNotFound,
)
from service_requests.domain.service_request import ServiceRequestStatus

PROBLEM_JSON = "application/problem+json"


async def test_unknown_route_returns_problem(api_client: AsyncClient) -> None:
    response = await api_client.get("/nope")

    assert response.status_code == 404
    assert response.headers["content-type"] == PROBLEM_JSON
    assert response.json() == {
        "type": "about:blank",
        "title": "Not Found",
        "status": 404,
        "detail": "Not Found",
        "instance": "/nope",
    }


async def test_method_not_allowed_keeps_allow_header(api_client: AsyncClient) -> None:
    response = await api_client.delete("/service-requests")

    assert response.status_code == 405
    assert response.headers["content-type"] == PROBLEM_JSON
    # Starlette informa los métodos de la primera ruta que coincide con la URL.
    assert "POST" in response.headers["allow"]


ERROR_CASES = {
    "not-available": RequestTypeNotAvailable("X", reason="not_found"),
    "not-found": ServiceRequestNotFound(uuid.uuid4()),
    "transition": InvalidStatusTransition(
        ServiceRequestStatus.PENDING, ServiceRequestStatus.COMPLETED
    ),
    "generic": DomainError("Generic business rule"),
    "secret": RuntimeError("secreto-interno"),
}


@pytest.fixture
async def error_client() -> AsyncIterator[AsyncClient]:
    """App mínima con rutas que lanzan cada error."""
    app = FastAPI()
    register_exception_handlers(app)

    @app.get("/raise/{case}")
    async def raise_error(case: str) -> None:
        raise ERROR_CASES[case]

    async with AsyncClient(
        transport=ASGITransport(app=app, raise_app_exceptions=False),
        base_url="http://test",
    ) as http_client:
        yield http_client


@pytest.mark.parametrize(
    ("case", "status"),
    [("not-available", 422), ("not-found", 404), ("transition", 409), ("generic", 400)],
)
async def test_domain_errors_map_to_status(
    error_client: AsyncClient, case: str, status: int
) -> None:
    response = await error_client.get(f"/raise/{case}")

    assert response.status_code == status
    assert response.headers["content-type"] == PROBLEM_JSON
    body = response.json()
    assert body["status"] == status
    assert body["detail"] == str(ERROR_CASES[case])
    assert body["instance"] == f"/raise/{case}"


async def test_unhandled_error_returns_500_without_details(
    error_client: AsyncClient,
) -> None:
    response = await error_client.get("/raise/secret")

    assert response.status_code == 500
    assert response.headers["content-type"] == PROBLEM_JSON
    assert response.json()["detail"] == "Internal server error"
    assert "secreto-interno" not in response.text
