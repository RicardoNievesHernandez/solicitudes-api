"""Pruebas del adaptador de Redis con un cliente falso (sin Docker)."""

import uuid
from datetime import UTC, datetime
from typing import Any, cast

import pytest
import redis.exceptions
from redis.asyncio import Redis

from service_requests.cache.redis_cache import (
    RedisServiceRequestCache,
    cache_key,
    create_redis_client,
)
from service_requests.config import Settings
from service_requests.domain.service_request import ServiceRequestStatus
from service_requests.schemas.service_requests import ServiceRequestRead
from service_requests.services.service_requests import CacheUnavailable


def _read() -> ServiceRequestRead:
    now = datetime.now(UTC)
    return ServiceRequestRead(
        id=uuid.uuid4(),
        type_code="DOCUMENT_PROCESSING",
        payload={"document_url": "u"},
        status=ServiceRequestStatus.PENDING,
        result=None,
        created_at=now,
        updated_at=now,
    )


class FakeRedis:
    """Implementa solo `get`, `set` y `delete`; lanza `error` si se le pasa uno."""

    def __init__(self, error: BaseException | None = None) -> None:
        self.error = error
        self.data: dict[str, bytes] = {}
        self.expirations: dict[str, int] = {}

    def _maybe_fail(self) -> None:
        if self.error is not None:
            raise self.error

    async def get(self, key: str) -> bytes | None:
        self._maybe_fail()
        return self.data.get(key)

    async def set(self, key: str, value: str, ex: int) -> None:
        self._maybe_fail()
        self.data[key] = value.encode()
        self.expirations[key] = ex

    async def delete(self, key: str) -> None:
        self._maybe_fail()
        self.data.pop(key, None)


def _cache(client: FakeRedis) -> RedisServiceRequestCache:
    return RedisServiceRequestCache(cast(Redis, client), ttl_seconds=60)


async def test_redis_cache_round_trip() -> None:
    client = FakeRedis()
    cache = _cache(client)
    read = _read()

    await cache.set(read)

    key = f"service_request:{read.id}"
    assert key == cache_key(read.id)
    assert key in client.data
    assert client.expirations[key] == 60
    assert await cache.get(read.id) == read

    await cache.invalidate(read.id)

    assert key not in client.data
    assert await cache.get(read.id) is None


@pytest.mark.parametrize(
    "error",
    [
        redis.exceptions.ConnectionError("down"),
        redis.exceptions.TimeoutError("slow"),
        OSError("socket"),
    ],
    ids=["redis-connection", "redis-timeout", "oserror"],
)
async def test_redis_cache_translates_errors(error: BaseException) -> None:
    cache = _cache(FakeRedis(error))
    read = _read()
    operations: list[Any] = [
        cache.get(read.id),
        cache.set(read),
        cache.invalidate(read.id),
    ]

    for operation in operations:
        with pytest.raises(CacheUnavailable) as exc_info:
            await operation
        assert exc_info.value.__cause__ is error


async def test_redis_cache_corrupt_value_is_miss() -> None:
    client = FakeRedis()
    service_request_id = uuid.uuid4()
    client.data[cache_key(service_request_id)] = b"{no-json"

    assert await _cache(client).get(service_request_id) is None


async def test_create_redis_client_timeouts() -> None:
    client = create_redis_client(Settings(_env_file=None, redis_timeout_seconds=0.25))
    try:
        kwargs = client.connection_pool.connection_kwargs
        assert kwargs["socket_timeout"] == 0.25
        assert kwargs["socket_connect_timeout"] == 0.25
        assert kwargs["retry_on_timeout"] is False
        assert client.get_retry().get_retries() == 0
    finally:
        await client.aclose()
