"""Repositorios falsos en memoria para las pruebas unitarias (sin Docker)."""

import uuid
from collections.abc import Sequence
from datetime import UTC, datetime

from service_requests.db.models import RequestType, ServiceRequest
from service_requests.domain.service_request import ServiceRequestStatus


def seed_request_types() -> dict[str, RequestType]:
    """Misma semilla que la migración 0002: 3 activos y 1 inactivo."""
    types = [
        RequestType(code="DOCUMENT_PROCESSING", name="Document processing"),
        RequestType(code="ORDER_PROCESSING", name="Order processing"),
        RequestType(code="DATA_ENRICHMENT", name="Data enrichment"),
    ]
    for request_type in types:
        request_type.is_active = True
    legacy = RequestType(code="LEGACY_IMPORT", name="Legacy import", is_active=False)
    return {request_type.code: request_type for request_type in [*types, legacy]}


class FakeRequestTypeRepository:
    """Catálogo en memoria."""

    def __init__(self, types: dict[str, RequestType]) -> None:
        self.types = types

    async def get(self, code: str) -> RequestType | None:
        return self.types.get(code)


class FakeServiceRequestRepository:
    """Solicitudes en memoria; completa lo que en la base pondrían los defaults."""

    def __init__(self) -> None:
        self.items: dict[uuid.UUID, ServiceRequest] = {}

    async def add(self, service_request: ServiceRequest) -> None:
        # Sin sesión no hay defaults de SQLAlchemy ni del servidor.
        if service_request.id is None:
            service_request.id = uuid.uuid4()
        now = datetime.now(UTC)
        if service_request.created_at is None:
            service_request.created_at = now
        if service_request.updated_at is None:
            service_request.updated_at = now
        self.items[service_request.id] = service_request

    async def get(self, service_request_id: uuid.UUID) -> ServiceRequest | None:
        return self.items.get(service_request_id)

    async def list_page(
        self, *, status: ServiceRequestStatus | None, offset: int, limit: int
    ) -> tuple[Sequence[ServiceRequest], int]:
        matching = [
            item
            for item in self.items.values()
            if status is None or item.status == status
        ]
        # Mismo orden que el repositorio real: created_at DESC, id ASC.
        matching.sort(key=lambda item: str(item.id))
        matching.sort(key=lambda item: item.created_at, reverse=True)
        return matching[offset : offset + limit], len(matching)
