"""Cliente de Redis y cache de lectura de solicitudes (patrón cache-aside)."""

from typing import Final
from uuid import UUID

from pydantic import ValidationError
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError

from service_requests.config import Settings
from service_requests.schemas.service_requests import ServiceRequestRead
from service_requests.services.service_requests import CacheUnavailable

KEY_PREFIX: Final = "service_request:"

# Errores que significan "Redis no respondió". Las excepciones de redis-py no
# heredan de las built-in, así que se nombran las dos familias.
REDIS_ERRORS: Final = (RedisError, OSError)


def create_redis_client(settings: Settings) -> Redis:
    """Cliente async con timeouts cortos y sin reintentos.

    Si Redis cae, la API degrada en menos de 1 s en lugar de esperar los
    timeouts de 5 s y los reintentos por defecto de redis-py. No abre
    conexiones al crearse.
    """
    return Redis.from_url(
        settings.redis_url,
        socket_timeout=settings.redis_timeout_seconds,
        socket_connect_timeout=settings.redis_timeout_seconds,
        retry=Retry(NoBackoff(), retries=0),
        retry_on_timeout=False,
    )


def cache_key(service_request_id: UUID) -> str:
    """Clave de una solicitud en Redis: `service_request:{uuid}`."""
    return f"{KEY_PREFIX}{service_request_id}"


class RedisServiceRequestCache:
    """Cumple `ServiceRequestCache`. Traduce los errores de Redis a `CacheUnavailable`.

    `invalidate` lo usa el worker cada vez que cambia el estado de una solicitud.
    """

    def __init__(self, client: Redis, ttl_seconds: int) -> None:
        self._client = client
        self._ttl_seconds = ttl_seconds

    async def get(self, service_request_id: UUID) -> ServiceRequestRead | None:
        try:
            raw: bytes | str | None = await self._client.get(
                cache_key(service_request_id)
            )
        except REDIS_ERRORS as exc:
            raise CacheUnavailable("redis get failed") from exc
        if raw is None:
            return None
        try:
            return ServiceRequestRead.model_validate_json(raw)
        except ValidationError:
            # Valor corrupto o de una versión vieja: se trata como MISS y se
            # sobrescribe con el dato de Postgres.
            return None

    async def set(self, service_request: ServiceRequestRead) -> None:
        try:
            await self._client.set(
                cache_key(service_request.id),
                service_request.model_dump_json(),
                ex=self._ttl_seconds,
            )
        except REDIS_ERRORS as exc:
            raise CacheUnavailable("redis set failed") from exc

    async def invalidate(self, service_request_id: UUID) -> None:
        try:
            await self._client.delete(cache_key(service_request_id))
        except REDIS_ERRORS as exc:
            raise CacheUnavailable("redis delete failed") from exc
