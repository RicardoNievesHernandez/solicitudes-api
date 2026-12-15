"""Repositorio del outbox: la API escribe eventos y el relay los lee y marca."""

from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from service_requests.db.models import Outbox


class SqlAlchemyOutboxRepository:
    """Cumple `OutboxRepository` (API) y `PendingOutboxRepository` (relay).

    No hace commit: en la API lo hace la sesión por request; en el relay,
    `outbox_transaction`.
    """

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, message: Outbox) -> None:
        self._session.add(message)
        # flush: si el INSERT falla, el error sale dentro del endpoint.
        await self._session.flush()

    async def lock_pending(self, limit: int) -> Sequence[Outbox]:
        """Eventos sin publicar, del más antiguo al más nuevo, bloqueados.

        `SKIP LOCKED`: otra réplica del relay salta las filas que este ya tomó.
        """
        stmt = (
            select(Outbox)
            .where(Outbox.published_at.is_(None))
            .order_by(Outbox.created_at, Outbox.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return (await self._session.scalars(stmt)).all()

    async def mark_published(self, ids: Sequence[UUID]) -> None:
        await self._session.execute(
            update(Outbox).where(Outbox.id.in_(ids)).values(published_at=func.now())
        )


@asynccontextmanager
async def outbox_transaction(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> AsyncIterator[SqlAlchemyOutboxRepository]:
    """Una transacción por lote del relay: commit al salir bien, rollback si falla.

    Los bloqueos `FOR UPDATE SKIP LOCKED` duran lo mismo que la transacción.
    """
    async with sessionmaker() as session, session.begin():
        yield SqlAlchemyOutboxRepository(session)
