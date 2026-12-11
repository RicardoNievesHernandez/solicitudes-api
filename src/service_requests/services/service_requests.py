"""Caso de uso de solicitudes de servicio: crear, consultar y listar.

El servicio depende de Protocols (no de clases concretas): la API inyecta las
implementaciones de SQLAlchemy y las pruebas unitarias, unas falsas en memoria.
Ni el servicio ni los repositorios hacen commit: lo hace la sesión por request.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Protocol
from uuid import UUID

from service_requests.db.models import RequestType, ServiceRequest
from service_requests.domain.errors import (
    RequestTypeNotAvailable,
    ServiceRequestNotFound,
)
from service_requests.domain.service_request import ServiceRequestStatus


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


@dataclass(frozen=True, slots=True)
class ServiceRequestPage:
    """Una página del listado de solicitudes."""

    items: Sequence[ServiceRequest]
    total: int
    page: int
    size: int


class ServiceRequestService:
    """Reglas de aplicación sobre las solicitudes de servicio."""

    def __init__(
        self,
        requests: ServiceRequestRepository,
        request_types: RequestTypeRepository,
    ) -> None:
        self._requests = requests
        self._request_types = request_types

    async def create(self, type_code: str, payload: dict[str, Any]) -> ServiceRequest:
        """Crea una solicitud en `PENDING` si su tipo existe y está activo."""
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
        # Día 3: aquí se agregará el evento al outbox (misma sesión).
        return service_request

    async def get(self, service_request_id: UUID) -> ServiceRequest:
        """Devuelve la solicitud o lanza `ServiceRequestNotFound`."""
        service_request = await self._requests.get(service_request_id)
        if service_request is None:
            raise ServiceRequestNotFound(service_request_id)
        return service_request

    async def list(
        self, *, status: ServiceRequestStatus | None, page: int, size: int
    ) -> ServiceRequestPage:
        """Lista paginada (la página empieza en 1), filtrada por estado si se pide."""
        items, total = await self._requests.list_page(
            status=status, offset=(page - 1) * size, limit=size
        )
        return ServiceRequestPage(items=items, total=total, page=page, size=size)
