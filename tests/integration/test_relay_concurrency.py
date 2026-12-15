"""Dos relays en paralelo no publican la misma fila (FOR UPDATE SKIP LOCKED)."""

import asyncio
import uuid
from functools import partial

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from service_requests.db.models import Outbox
from service_requests.repositories.outbox import outbox_transaction
from service_requests.services.outbox_relay import OutboxRelay

pytestmark = pytest.mark.integration


class SlowRecordingPublisher:
    """Publisher falso: tarda un poco por mensaje para que los lotes se solapen."""

    def __init__(self, delay: float) -> None:
        self.delay = delay
        self.published: list[uuid.UUID] = []

    async def publish(self, message: Outbox) -> None:
        await asyncio.sleep(self.delay)
        self.published.append(message.id)


async def test_two_relays_do_not_publish_same_row(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with sessionmaker.begin() as session:
        for _ in range(20):
            aggregate_id = uuid.uuid4()
            session.add(
                Outbox(
                    aggregate_id=aggregate_id,
                    event_type="service_request.created",
                    payload={"service_request_id": str(aggregate_id)},
                )
            )

    publishers = [SlowRecordingPublisher(0.05), SlowRecordingPublisher(0.05)]
    relays = [
        OutboxRelay(
            partial(outbox_transaction, sessionmaker),
            publisher,
            batch_size=10,
            poll_interval_seconds=1,
        )
        for publisher in publishers
    ]

    results = await asyncio.gather(*(relay.publish_batch() for relay in relays))

    all_ids = [i for publisher in publishers for i in publisher.published]
    assert len(all_ids) == 20
    assert len(set(all_ids)) == 20
    assert [result.published for result in results] == [10, 10]
    async with sessionmaker() as session:
        pending = await session.scalar(
            select(func.count())
            .select_from(Outbox)
            .where(Outbox.published_at.is_(None))
        )
    assert pending == 0
