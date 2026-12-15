"""Implementaciones falsas en memoria para las pruebas unitarias (sin Docker)."""

import asyncio
import uuid
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from service_requests.db.models import Outbox, RequestType, ServiceRequest
from service_requests.domain.service_request import ServiceRequestStatus
from service_requests.schemas.service_requests import ServiceRequestRead
from service_requests.services.outbox_relay import PublishFailed
from service_requests.services.service_requests import CacheUnavailable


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


class FakeOutboxRepository:
    """Outbox en memoria (lado de la API)."""

    def __init__(self) -> None:
        self.messages: list[Outbox] = []

    async def add(self, message: Outbox) -> None:
        if message.id is None:
            message.id = uuid.uuid4()
        if message.created_at is None:
            message.created_at = datetime.now(UTC)
        self.messages.append(message)


class FakeServiceRequestCache:
    """Cache en memoria; `fail_get`/`fail_set` simulan un Redis caído."""

    def __init__(self) -> None:
        self.items: dict[uuid.UUID, ServiceRequestRead] = {}
        self.fail_get = False
        self.fail_set = False
        self.gets = 0
        self.sets = 0
        self.invalidations = 0

    async def get(self, service_request_id: uuid.UUID) -> ServiceRequestRead | None:
        self.gets += 1
        if self.fail_get:
            raise CacheUnavailable("get") from TimeoutError()
        return self.items.get(service_request_id)

    async def set(self, service_request: ServiceRequestRead) -> None:
        if self.fail_set:
            raise CacheUnavailable("set") from ConnectionError()
        self.sets += 1
        self.items[service_request.id] = service_request

    async def invalidate(self, service_request_id: uuid.UUID) -> None:
        self.invalidations += 1
        self.items.pop(service_request_id, None)


def make_outbox(request_id: str | None = "req-1") -> Outbox:
    """Evento del outbox con id y fecha, como lo devolvería la base."""
    aggregate_id = uuid.uuid4()
    return Outbox(
        id=uuid.uuid4(),
        aggregate_id=aggregate_id,
        event_type="service_request.created",
        payload={"service_request_id": str(aggregate_id), "type_code": "X"},
        created_at=datetime.now(UTC),
        request_id=request_id,
    )


class FakePendingOutbox:
    """Outbox en memoria (lado del relay) con registro de commits y rollbacks."""

    def __init__(self, messages: Sequence[Outbox] = ()) -> None:
        self.messages = list(messages)
        self.published_ids: list[uuid.UUID] = []
        self.mark_calls = 0
        self.commits = 0
        self.rollbacks = 0

    async def lock_pending(self, limit: int) -> Sequence[Outbox]:
        pending = [m for m in self.messages if m.id not in self.published_ids]
        return pending[:limit]

    async def mark_published(self, ids: Sequence[uuid.UUID]) -> None:
        self.mark_calls += 1
        self.published_ids.extend(ids)

    @asynccontextmanager
    async def scope(self) -> AsyncIterator[FakePendingOutbox]:
        """Simula `outbox_transaction`: commit al salir bien, rollback si falla."""
        try:
            yield self
        except BaseException:
            self.rollbacks += 1
            raise
        else:
            self.commits += 1


class RecordingPublisher:
    """Guarda lo publicado; lanza `PublishFailed` en el intento número `fail_on`."""

    def __init__(self, fail_on: int | None = None, delay: float = 0) -> None:
        self.fail_on = fail_on
        self.delay = delay
        self.attempts = 0
        self.published: list[Outbox] = []
        self._changed = asyncio.Event()

    async def publish(self, message: Outbox) -> None:
        self.attempts += 1
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.fail_on is not None and self.attempts == self.fail_on:
            raise PublishFailed("simulated") from ConnectionError("broker down")
        self.published.append(message)
        self._changed.set()

    async def wait_for(self, count: int) -> None:
        """Espera hasta que haya al menos `count` mensajes publicados."""
        while len(self.published) < count:
            self._changed.clear()
            await self._changed.wait()
