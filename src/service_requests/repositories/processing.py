"""Repositorio del worker: inbox (idempotencia) y bloqueo de la solicitud."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from service_requests.db.models import Inbox, ServiceRequest


class SqlAlchemyProcessingRepository:
    """Cumple `ProcessingRepository`.

    No hace commit: lo hace `processing_transaction`.
    """

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def is_processed(self, message_id: str) -> bool:
        stmt = select(Inbox.message_id).where(Inbox.message_id == message_id)
        return (await self._session.scalar(stmt)) is not None

    async def get_for_update(self, service_request_id: UUID) -> ServiceRequest | None:
        """Lee la solicitud con `SELECT … FOR UPDATE`.

        Dos copias del mismo mensaje en paralelo se serializan aquí: la segunda
        espera a que la primera haga commit.
        """
        stmt = (
            select(ServiceRequest)
            .where(ServiceRequest.id == service_request_id)
            .with_for_update()
        )
        return await self._session.scalar(stmt)

    async def mark_processed(self, message_id: str) -> bool:
        """`INSERT … ON CONFLICT DO NOTHING RETURNING`: sin fila = ya existía."""
        stmt = (
            insert(Inbox)
            .values(message_id=message_id)
            .on_conflict_do_nothing(index_elements=[Inbox.message_id])
            .returning(Inbox.message_id)
        )
        return (await self._session.scalar(stmt)) is not None


@asynccontextmanager
async def processing_transaction(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> AsyncIterator[SqlAlchemyProcessingRepository]:
    """Una transacción corta: commit al salir bien, rollback si sale con excepción.

    Los cambios de estado se hacen sobre los objetos ORM (así `onupdate` de
    `updated_at` aplica) y se envían en el commit.
    """
    async with sessionmaker() as session, session.begin():
        yield SqlAlchemyProcessingRepository(session)
