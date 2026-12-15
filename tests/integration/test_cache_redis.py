"""Cache-aside de `GET /service-requests/{id}` contra Redis y Postgres reales."""

import socket
import time
import uuid

import pytest
from app_helpers import app_client
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from service_requests.cache.redis_cache import (
    RedisServiceRequestCache,
    cache_key,
    create_redis_client,
)
from service_requests.config import Settings

pytestmark = pytest.mark.integration

BODY = {"type_code": "DOCUMENT_PROCESSING", "payload": {"document_url": "u"}}


def _free_port() -> int:
    """Puerto que estuvo libre: se abre y se cierra un socket para obtenerlo."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
    return port


async def test_get_miss_then_hit_with_ttl(
    db_client: AsyncClient, redis_client: Redis
) -> None:
    created = (await db_client.post("/service-requests", json=BODY)).json()

    first = await db_client.get(f"/service-requests/{created['id']}")
    second = await db_client.get(f"/service-requests/{created['id']}")

    assert first.headers["x-cache"] == "MISS"
    assert second.headers["x-cache"] == "HIT"
    assert first.json() == second.json() == created
    ttl = await redis_client.ttl(cache_key(uuid.UUID(created["id"])))
    assert 0 < ttl <= 60


async def test_invalidate_forces_miss(
    db_client: AsyncClient, redis_client: Redis
) -> None:
    created = (await db_client.post("/service-requests", json=BODY)).json()
    url = f"/service-requests/{created['id']}"
    await db_client.get(url)
    assert (await db_client.get(url)).headers["x-cache"] == "HIT"

    await RedisServiceRequestCache(redis_client, 60).invalidate(
        uuid.UUID(created["id"])
    )

    assert (await db_client.get(url)).headers["x-cache"] == "MISS"


async def test_get_bypass_when_redis_unreachable(
    settings: Settings,
    sessionmaker: async_sessionmaker[AsyncSession],
    db_client: AsyncClient,
) -> None:
    created = (await db_client.post("/service-requests", json=BODY)).json()
    unreachable = create_redis_client(
        Settings(
            _env_file=None,
            redis_host="127.0.0.1",
            redis_port=_free_port(),
            redis_timeout_seconds=0.5,
        )
    )
    try:
        async with app_client(settings, sessionmaker, unreachable) as client:
            start = time.perf_counter()
            response = await client.get(f"/service-requests/{created['id']}")
            elapsed = time.perf_counter() - start
    finally:
        await unreachable.aclose()

    assert response.status_code == 200
    assert response.headers["x-cache"] == "BYPASS"
    assert response.json() == created
    assert elapsed < 1.5
