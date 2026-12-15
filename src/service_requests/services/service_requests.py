"""Caso de uso de solicitudes de servicio: crear, consultar y listar.

El servicio depende de Protocols (no de clases concretas): la API inyecta las
implementaciones de SQLAlchemy y Redis, y las pruebas unitarias, unas falsas en
memoria. Ni el servicio ni los repositorios hacen commit: lo hace la sesión por
request.
"""

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Literal, Protocol
from uuid import UUID

from service_requests.db.models import Outbox, RequestType, ServiceRequest
from service_requests.domain.errors import (
    RequestTypeNotAvailable,
    ServiceRequestNotFound,
)
from service_requests.domain.events import SERVICE_REQUEST_CREATED
from service_requests.domain.service_request import ServiceRequestStatus

# Modelo de lectura compartido: es lo que se guarda en el cache.
from service_requests.schemas.service_requests import ServiceRequestRead

logger = logging.getLogger(__name__)

CacheStatus = Literal["HIT", "MISS", "BYPASS"]


class ServiceRequestRepository(Protocol):
    """Acceso a las solicitudes de servicio."""

    async def add(self, service_request: ServiceRequest) -> None:
        """Agrega la solicitud y la envía a la base (flush, sin commit)."""
        ...

    async def get(self, service_request_id: UUID) -> ServiceRequest | None: ...

    async def list_page(
        self, *, status: ServiceRequestStatus | None, offset: int, limit: int
    ) -> tuple[Sequence[ServiceRequest], int]:
        """Devuelve `(items, total)`; `total` cuenta todos los que cumplen el filtro."""
        ...


class RequestTypeRepository(Protocol):
    """Acceso al catálogo de tipos de solicitud."""

    async def get(self, code: str) -> RequestType | None: ...


class OutboxRepository(Protocol):
    """Escritura de eventos en el outbox (misma sesión que la solicitud)."""

    async def add(self, message: Outbox) -> None: ...


class CacheUnavailable(Exception):
    """El cache no respondió. La lanzan los adaptadores; no es un error de dominio."""


class ServiceRequestCache(Protocol):
    """Cache de lectura de solicitudes. Lanza `CacheUnavailable` si no responde."""

    async def get(self, service_request_id: UUID) -> ServiceRequestRead | None: ...

    async def set(self, service_request: ServiceRequestRead) -> None: ...

    async def invalidate(self, service_request_id: UUID) -> None: ...


@dataclass(frozen=True, slots=True)
class ServiceRequestPage:
    """Una página del listado de solicitudes."""

    items: Sequence[ServiceRequest]
    total: int
    page: int
    size: int


@dataclass(frozen=True, slots=True)
class CachedServiceRequest:
    """Una solicitud leída con cache-aside y de dónde salió."""

    service_request: ServiceRequestRead
    cache_status: CacheStatus


class ServiceRequestService:
    """Reglas de aplicación sobre las solicitudes de servicio."""

    def __init__(
        self,
        requests: ServiceRequestRepository,
        request_types: RequestTypeRepository,
        outbox: OutboxRepository,
        cache: ServiceRequestCache,
    ) -> None:
        self._requests = requests
        self._request_types = request_types
        self._outbox = outbox
        self._cache = cache

    async def create(
        self,
        type_code: str,
        payload: dict[str, Any],
        *,
        request_id: str | None = None,
    ) -> ServiceRequest:
        """Crea una solicitud en `PENDING` y su evento `service_request.created`.

        La solicitud y el evento van en la misma sesión: se guardan juntos o
        ninguno (Transactional Outbox). `request_id` es el X-Request-ID de la
        petición; viaja con el evento para correlacionar logs.
        """
        request_type = await self._request_types.get(type_code)
        if request_type is None:
            raise RequestTypeNotAvailable(type_code, reason="not_found")
        if not request_type.is_active:
            raise RequestTypeNotAvailable(type_code, reason="inactive")

        service_request = ServiceRequest(
            type_code=type_code,
            payload=payload,
            status=ServiceRequestStatus.PENDING,
        )
        await self._requests.add(service_request)
        # Payload mínimo: el worker leerá el resto de Postgres por id.
        await self._outbox.add(
            Outbox(
                aggregate_id=service_request.id,
                event_type=SERVICE_REQUEST_CREATED,
                payload={
                    "service_request_id": str(service_request.id),
                    "type_code": service_request.type_code,
                },
                request_id=request_id,
            )
        )
        return service_request

    async def get(self, service_request_id: UUID) -> ServiceRequest:
        """Devuelve la solicitud o lanza `ServiceRequestNotFound`."""
        service_request = await self._requests.get(service_request_id)
        if service_request is None:
            raise ServiceRequestNotFound(service_request_id)
        return service_request

    async def get_cached(self, service_request_id: UUID) -> CachedServiceRequest:
        """Cache-aside: Redis primero; si no está, Postgres y se guarda con TTL.

        Si Redis falla en cualquier paso, responde con el dato de Postgres y
        `BYPASS`. No hay cache negativa: un id inexistente lanza
        `ServiceRequestNotFound` y no se guarda.
        """
        try:
            cached = await self._cache.get(service_request_id)
        except CacheUnavailable as exc:
            self._log_unavailable("get", service_request_id, exc)
            read = ServiceRequestRead.model_validate(await self.get(service_request_id))
            return CachedServiceRequest(read, "BYPASS")

        if cached is not None:
            logger.debug(
                "cache_hit", extra={"service_request_id": str(service_request_id)}
            )
            return CachedServiceRequest(cached, "HIT")

        read = ServiceRequestRead.model_validate(await self.get(service_request_id))
        try:
            await self._cache.set(read)
        except CacheUnavailable as exc:
            self._log_unavailable("set", service_request_id, exc)
            return CachedServiceRequest(read, "BYPASS")
        logger.debug(
            "cache_miss", extra={"service_request_id": str(service_request_id)}
        )
        return CachedServiceRequest(read, "MISS")

    async def list(
        self, *, status: ServiceRequestStatus | None, page: int, size: int
    ) -> ServiceRequestPage:
        """Lista paginada (la página empieza en 1), filtrada por estado si se pide."""
        items, total = await self._requests.list_page(
            status=status, offset=(page - 1) * size, limit=size
        )
        return ServiceRequestPage(items=items, total=total, page=page, size=size)

    @staticmethod
    def _log_unavailable(
        operation: str, service_request_id: UUID, exc: CacheUnavailable
    ) -> None:
        cause = exc.__cause__ if exc.__cause__ is not None else exc
        logger.warning(
            "cache_unavailable",
            extra={
                "operation": operation,
                "service_request_id": str(service_request_id),
                "error": type(cause).__name__,
            },
        )
