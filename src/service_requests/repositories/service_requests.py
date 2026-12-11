"""Repositorio de solicitudes de servicio."""

from collections.abc import Sequence
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from service_requests.db.models import ServiceRequest
from service_requests.domain.service_request import ServiceRequestStatus


class SqlAlchemyServiceRequestRepository:
    """Cumple el Protocol `ServiceRequestRepository`. No hace commit."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, service_request: ServiceRequest) -> None:
        self._session.add(service_request)
        # flush: ejecuta el INSERT y trae created_at/updated_at (eager_defaults).
        await self._session.flush()

    async def get(self, service_request_id: UUID) -> ServiceRequest | None:
        return await self._session.get(ServiceRequest, service_request_id)

    async def list_page(
        self, *, status: ServiceRequestStatus | None, offset: int, limit: int
    ) -> tuple[Sequence[ServiceRequest], int]:
        filters = [] if status is None else [ServiceRequest.status == status]

        total_stmt = select(func.count()).select_from(ServiceRequest).where(*filters)
        total = await self._session.scalar(total_stmt) or 0

        # Más recientes primero; `id` desempata para que la paginación sea estable.
        items_stmt = (
            select(ServiceRequest)
            .where(*filters)
            .order_by(ServiceRequest.created_at.desc(), ServiceRequest.id)
            .offset(offset)
            .limit(limit)
        )
        items = (await self._session.scalars(items_stmt)).all()
        return items, total
