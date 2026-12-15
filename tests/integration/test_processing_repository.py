"""Repositorio del worker contra Postgres real: inbox ON CONFLICT y FOR UPDATE."""

import asyncio
import uuid

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from service_requests.db.models import Inbox, ServiceRequest
from service_requests.repositories.processing import processing_transaction

pytestmark = pytest.mark.integration


async def _create_request(sessionmaker: async_sessionmaker[AsyncSession]) -> uuid.UUID:
    async with sessionmaker() as session, session.begin():
        service_request = ServiceRequest(type_code="DOCUMENT_PROCESSING", payload={})
        session.add(service_request)
        await session.flush()
        return service_request.id


async def test_mark_processed_on_conflict(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with processing_transaction(sessionmaker) as repository:
        assert await repository.is_processed("m-1") is False
        assert await repository.mark_processed("m-1") is True

    async with processing_transaction(sessionmaker) as repository:
        assert await repository.is_processed("m-1") is True
        assert await repository.mark_processed("m-1") is False

    async with sessionmaker() as session:
        count = await session.scalar(select(func.count()).select_from(Inbox))
    assert count == 1


async def test_get_for_update_serializes(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    service_request_id = await _create_request(sessionmaker)
    events: list[str] = []

    async def second_transaction() -> None:
        async with processing_transaction(sessionmaker) as repository:
            await repository.get_for_update(service_request_id)
            events.append("second_locked")

    async with processing_transaction(sessionmaker) as repository:
        assert await repository.get_for_update(service_request_id) is not None
        second = asyncio.create_task(second_transaction())
        await asyncio.sleep(0.5)
        # Sigue esperando el bloqueo de la primera transacción.
        assert not second.done()
        events.append("first_commit")

    await asyncio.wait_for(second, timeout=5)
    assert events == ["first_commit", "second_locked"]


async def test_get_for_update_missing_returns_none(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with processing_transaction(sessionmaker) as repository:
        assert await repository.get_for_update(uuid.uuid4()) is None
