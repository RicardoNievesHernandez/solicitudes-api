"""Pruebas de `RequestIdMiddleware` y del log de cada petición."""

import json
import uuid
from typing import Any

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from service_requests.api.middleware import REQUEST_ID_HEADER


def _is_uuid(value: str) -> bool:
    try:
        uuid.UUID(value)
    except ValueError:
        return False
    return True


def _events(caplog: pytest.LogCaptureFixture, event: str) -> list[dict[str, Any]]:
    """Registros de structlog: el `msg` del LogRecord es el diccionario del evento."""
    return [
        record.msg
        for record in caplog.records
        if isinstance(record.msg, dict) and record.msg.get("event") == event
    ]


async def test_request_id_generated_when_missing(client: AsyncClient) -> None:
    response = await client.get("/health")

    assert _is_uuid(response.headers["x-request-id"])


async def test_request_id_respected_when_valid(client: AsyncClient) -> None:
    response = await client.get("/health", headers={REQUEST_ID_HEADER: "demo-123"})

    assert response.headers["x-request-id"] == "demo-123"


@pytest.mark.parametrize(
    "sent",
    ["a" * 65, "con espacio", "año-1", ""],
    ids=["65-chars", "space", "non-ascii", "empty"],
)
async def test_request_id_replaced_when_invalid(client: AsyncClient, sent: str) -> None:
    response = await client.get(
        "/health", headers={REQUEST_ID_HEADER: sent.encode("utf-8")}
    )

    returned = response.headers["x-request-id"]
    assert returned != sent
    assert _is_uuid(returned)


async def test_request_id_on_problem_responses(api_client: AsyncClient) -> None:
    not_found = await api_client.get("/nope", headers={REQUEST_ID_HEADER: "r-404"})
    invalid = await api_client.post(
        "/service-requests", json={}, headers={REQUEST_ID_HEADER: "r-422"}
    )

    assert not_found.status_code == 404
    assert not_found.headers["x-request-id"] == "r-404"
    assert invalid.status_code == 422
    assert invalid.headers["x-request-id"] == "r-422"


async def test_unhandled_error_logs_and_returns_request_id(
    app: FastAPI, capsys: pytest.CaptureFixture[str]
) -> None:
    @app.get("/boom")
    async def boom() -> None:
        raise RuntimeError("secreto")

    async with AsyncClient(
        transport=ASGITransport(app=app, raise_app_exceptions=False),
        base_url="http://test",
    ) as http_client:
        response = await http_client.get("/boom", headers={REQUEST_ID_HEADER: "e-500"})

    assert response.status_code == 500
    assert response.headers["x-request-id"] == "e-500"
    assert "secreto" not in response.text
    # Las líneas JSON que escribió configure_logging en stdout.
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    [error] = [line for line in lines if line["event"] == "unhandled_error"]
    assert error["request_id"] == "e-500"
    assert error["level"] == "error"
    assert "RuntimeError" in error["exception"]
    [completed] = [line for line in lines if line["event"] == "request_completed"]
    assert completed["status_code"] == 500
    assert completed["request_id"] == "e-500"


async def test_request_completed_log(
    client: AsyncClient, caplog: pytest.LogCaptureFixture
) -> None:
    await client.get("/health", headers={REQUEST_ID_HEADER: "log-1"})

    [event] = _events(caplog, "request_completed")
    assert event["method"] == "GET"
    assert event["path"] == "/health"
    assert event["status_code"] == 200
    assert isinstance(event["duration_ms"], float)
    assert event["request_id"] == "log-1"


async def test_request_ids_do_not_leak(
    client: AsyncClient, caplog: pytest.LogCaptureFixture
) -> None:
    await client.get("/health", headers={REQUEST_ID_HEADER: "first"})
    await client.get("/health", headers={REQUEST_ID_HEADER: "second"})

    events = _events(caplog, "request_completed")
    assert [event["request_id"] for event in events] == ["first", "second"]
