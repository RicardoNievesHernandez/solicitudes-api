"""Repositorio del catálogo de tipos de solicitud."""

from sqlalchemy.ext.asyncio import AsyncSession

from service_requests.db.models import RequestType


class SqlAlchemyRequestTypeRepository:
    """Cumple el Protocol `RequestTypeRepository`."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(self, code: str) -> RequestType | None:
        return await self._session.get(RequestType, code)
