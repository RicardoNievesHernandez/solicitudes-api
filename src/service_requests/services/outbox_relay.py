"""Caso de uso del outbox relay: publica los eventos pendientes del outbox.

No conoce aio-pika ni SQLAlchemy: depende de Protocols. El proceso que lo arma
con las implementaciones reales está en `messaging/outbox_relay.py`.
"""

import asyncio
import logging
from collections.abc import Callable, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import Protocol
from uuid import UUID

from service_requests.db.models import Outbox

logger = logging.getLogger(__name__)


class PublishFailed(Exception):
    """El broker no confirmó el mensaje (caído, nack, no enrutable o timeout)."""


class EventPublisher(Protocol):
    """Publica un evento del outbox en el broker de mensajes."""

    async def publish(self, message: Outbox) -> None:
        """Publica y espera el confirm. Lanza `PublishFailed` si no se confirmó."""
        ...


class PendingOutboxRepository(Protocol):
    """Lectura con bloqueo y marcado de eventos pendientes (lo usa el relay)."""

    async def lock_pending(self, limit: int) -> Sequence[Outbox]: ...

    async def mark_published(self, ids: Sequence[UUID]) -> None: ...


# Abre una transacción y entrega el repositorio; commit al salir bien.
OutboxScope = Callable[[], AbstractAsyncContextManager[PendingOutboxRepository]]


@dataclass(frozen=True, slots=True)
class BatchResult:
    """Resultado de un lote."""

    published: int
    failed: bool  # True si el lote se cortó por PublishFailed


class OutboxRelay:
    """Publica el outbox por lotes hasta que se le pida detenerse."""

    def __init__(
        self,
        outbox_scope: OutboxScope,
        publisher: EventPublisher,
        *,
        batch_size: int,
        poll_interval_seconds: float,
    ) -> None:
        self._outbox_scope = outbox_scope
        self._publisher = publisher
        self._batch_size = batch_size
        self._poll_interval_seconds = poll_interval_seconds

    async def publish_batch(self) -> BatchResult:
        """Un lote por transacción: bloquea, publica uno a uno y marca los confirmados.

        Ante `PublishFailed` deja de publicar el lote; los ya confirmados se
        marcan y se hace commit; el resto queda pendiente (sus bloqueos se
        liberan con el commit).
        """
        async with self._outbox_scope() as outbox:
            pending = await outbox.lock_pending(self._batch_size)
            published: list[UUID] = []
            failed = False
            for message in pending:
                extra = {
                    "message_id": str(message.id),
                    "request_id": message.request_id,
                    "event_type": message.event_type,
                }
                try:
                    await self._publisher.publish(message)
                except PublishFailed:
                    logger.warning("outbox_publish_failed", extra=extra, exc_info=True)
                    failed = True
                    break
                logger.info("outbox_event_published", extra=extra)
                published.append(message.id)
            if published:
                await outbox.mark_published(published)
        return BatchResult(len(published), failed)

    async def run(self, stop: asyncio.Event) -> None:
        """Ciclo hasta que `stop` se active.

        - Lote lleno sin fallos: el siguiente lote va de inmediato (vacía el atraso).
        - Lote incompleto, fallo de publicación o excepción (p. ej. Postgres
          caído): espera `poll_interval_seconds` o hasta que llegue `stop`.
        """
        while not stop.is_set():
            try:
                result = await self.publish_batch()
            except Exception:
                logger.exception("outbox_relay_cycle_failed")
            else:
                if not result.failed and result.published == self._batch_size:
                    continue
            await self._wait(stop)

    async def _wait(self, stop: asyncio.Event) -> None:
        try:
            async with asyncio.timeout(self._poll_interval_seconds):
                await stop.wait()
        except TimeoutError:
            pass
