"""Los 3 endpoints de solicitudes contra PostgreSQL (y Redis) reales."""

import uuid

import pytest
from app_helpers import app_client
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from service_requests.config import Settings
from service_requests.repositories.outbox import SqlAlchemyOutboxRepository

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
    assert fetched.headers["x-cache"] == "MISS"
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


async def test_create_writes_outbox_in_same_transaction(
    db_client: AsyncClient, engine: AsyncEngine
) -> None:
    response = await db_client.post(
        "/service-requests",
        json={"type_code": "DOCUMENT_PROCESSING", "payload": {"k": "v"}},
        headers={"X-Request-ID": "it-req-1"},
    )
    created = response.json()

    async with engine.connect() as connection:
        rows = (
            await connection.execute(
                text(
                    "SELECT aggregate_id, event_type, payload, request_id, "
                    "published_at FROM outbox"
                )
            )
        ).all()

    assert len(rows) == 1
    row = rows[0]
    assert str(row.aggregate_id) == created["id"]
    assert row.event_type == "service_request.created"
    assert row.payload == {
        "service_request_id": created["id"],
        "type_code": "DOCUMENT_PROCESSING",
    }
    assert row.request_id == "it-req-1"
    assert row.published_at is None


async def test_outbox_failure_rolls_back_request(
    monkeypatch: pytest.MonkeyPatch,
    settings: Settings,
    sessionmaker: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    engine: AsyncEngine,
) -> None:
    async def failing_add(self: SqlAlchemyOutboxRepository, message: object) -> None:
        raise RuntimeError("outbox down")

    monkeypatch.setattr(SqlAlchemyOutboxRepository, "add", failing_add)

    async with app_client(
        settings, sessionmaker, redis_client, raise_app_exceptions=False
    ) as client:
        response = await client.post(
            "/service-requests",
            json={"type_code": "DOCUMENT_PROCESSING", "payload": {}},
        )

    assert response.status_code == 500
    assert response.headers["content-type"] == PROBLEM_JSON
    async with engine.connect() as connection:
        outbox = await connection.scalar(text("SELECT count(*) FROM outbox"))
    assert await _count(engine) == 0
    assert outbox == 0
