"""Los 3 endpoints de solicitudes contra PostgreSQL real."""

import uuid

import pytest
from httpx import AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

pytestmark = pytest.mark.integration

PROBLEM_JSON = "application/problem+json"


async def _count(engine: AsyncEngine) -> int:
    async with engine.connect() as connection:
        return int(
            await connection.scalar(text("SELECT count(*) FROM service_requests"))
        )


async def _create(client: AsyncClient, type_code: str) -> dict[str, object]:
    response = await client.post(
        "/service-requests", json={"type_code": type_code, "payload": {"k": "v"}}
    )
    assert response.status_code == 201
    body: dict[str, object] = response.json()
    return body


async def test_create_201_and_get(db_client: AsyncClient) -> None:
    response = await db_client.post(
        "/service-requests",
        json={"type_code": "DOCUMENT_PROCESSING", "payload": {"document_url": "u"}},
    )

    assert response.status_code == 201
    created = response.json()
    assert response.headers["location"] == f"/service-requests/{created['id']}"
    assert created["status"] == "PENDING"
    assert created["created_at"]
    assert created["updated_at"]

    fetched = await db_client.get(f"/service-requests/{created['id']}")

    assert fetched.status_code == 200
    assert fetched.json() == created


async def test_create_unknown_type_422(
    db_client: AsyncClient, engine: AsyncEngine
) -> None:
    response = await db_client.post(
        "/service-requests", json={"type_code": "NOPE", "payload": {}}
    )

    assert response.status_code == 422
    assert response.headers["content-type"] == PROBLEM_JSON
    assert await _count(engine) == 0


async def test_create_inactive_type_422(
    db_client: AsyncClient, engine: AsyncEngine
) -> None:
    response = await db_client.post(
        "/service-requests", json={"type_code": "LEGACY_IMPORT", "payload": {}}
    )

    assert response.status_code == 422
    assert response.headers["content-type"] == PROBLEM_JSON
    assert response.json()["detail"] == "Request type 'LEGACY_IMPORT' is not active"
    assert await _count(engine) == 0


async def test_get_unknown_id_404(db_client: AsyncClient) -> None:
    response = await db_client.get(f"/service-requests/{uuid.uuid4()}")

    assert response.status_code == 404
    assert response.headers["content-type"] == PROBLEM_JSON


async def test_list_filters_and_paginates(
    db_client: AsyncClient, engine: AsyncEngine
) -> None:
    first = await _create(db_client, "DOCUMENT_PROCESSING")
    second = await _create(db_client, "ORDER_PROCESSING")
    third = await _create(db_client, "DOCUMENT_PROCESSING")
    async with engine.begin() as connection:
        await connection.execute(
            text("UPDATE service_requests SET status = 'COMPLETED' WHERE id = :id"),
            {"id": first["id"]},
        )

    pending = (await db_client.get("/service-requests?status=PENDING")).json()
    assert pending["total"] == 2
    assert {item["id"] for item in pending["items"]} == {second["id"], third["id"]}

    page1 = (await db_client.get("/service-requests?page=1&size=2")).json()
    assert page1["total"] == 3
    # Más recientes primero.
    assert [item["id"] for item in page1["items"]] == [third["id"], second["id"]]

    page2 = (await db_client.get("/service-requests?page=2&size=2")).json()
    assert [item["id"] for item in page2["items"]] == [first["id"]]

    empty = (await db_client.get("/service-requests?page=5")).json()
    assert empty["items"] == []
    assert empty["total"] == 3


async def test_list_size_over_100_422(db_client: AsyncClient) -> None:
    response = await db_client.get("/service-requests?size=101")

    assert response.status_code == 422
    assert response.headers["content-type"] == PROBLEM_JSON
