"""Outbox relay y topología contra RabbitMQ (y Postgres) reales."""

import json
import uuid
from functools import partial

import aio_pika
import pytest
from aio_pika import ExchangeType
from aio_pika.abc import AbstractChannel
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from service_requests.cache.readiness import RedisCheck
from service_requests.db.models import Outbox
from service_requests.messaging.publisher import RabbitMQEventPublisher
from service_requests.messaging.readiness import RabbitMQCheck
from service_requests.messaging.topology import (
    DEAD_LETTER_EXCHANGE,
    DEAD_LETTER_QUEUE,
    EXCHANGE,
    PROCESS_QUEUE,
    declare_topology,
)
from service_requests.repositories.outbox import outbox_transaction
from service_requests.services.outbox_relay import (
    BatchResult,
    OutboxRelay,
    PublishFailed,
)

pytestmark = pytest.mark.integration


async def test_relay_publishes_pending_to_queue(
    db_client: AsyncClient,
    engine: AsyncEngine,
    sessionmaker: async_sessionmaker[AsyncSession],
    amqp_channel: AbstractChannel,
) -> None:
    created = (
        await db_client.post(
            "/service-requests",
            json={"type_code": "DOCUMENT_PROCESSING", "payload": {"k": "v"}},
            headers={"X-Request-ID": "it-relay-1"},
        )
    ).json()
    exchange = await declare_topology(amqp_channel)
    relay = OutboxRelay(
        partial(outbox_transaction, sessionmaker),
        RabbitMQEventPublisher(exchange, 5),
        batch_size=50,
        poll_interval_seconds=1,
    )

    assert await relay.publish_batch() == BatchResult(1, False)

    async with engine.connect() as connection:
        row = (
            await connection.execute(text("SELECT id, published_at FROM outbox"))
        ).one()
    queue = await amqp_channel.declare_queue(PROCESS_QUEUE, passive=True)
    message = await queue.get(timeout=5)
    assert message is not None
    await message.ack()
    assert message.message_id == str(row.id)
    assert message.correlation_id == "it-relay-1"
    assert message.type == "service_request.created"
    assert message.headers == {
        "event_type": "service_request.created",
        "x-request-id": "it-relay-1",
    }
    assert message.content_type == "application/json"
    assert message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
    assert message.routing_key == "service_request.created"
    assert json.loads(message.body) == {
        "service_request_id": created["id"],
        "type_code": "DOCUMENT_PROCESSING",
    }
    assert row.published_at is not None

    assert await relay.publish_batch() == BatchResult(0, False)


async def test_declare_topology_is_idempotent(rabbitmq_url: str) -> None:
    connection = await aio_pika.connect(rabbitmq_url)
    try:
        await declare_topology(await connection.channel())
        channel = await connection.channel()
        await declare_topology(channel)

        for queue_name in (PROCESS_QUEUE, DEAD_LETTER_QUEUE):
            await channel.declare_queue(queue_name, passive=True)
        for exchange_name in (EXCHANGE, DEAD_LETTER_EXCHANGE):
            await channel.get_exchange(exchange_name, ensure=True)
    finally:
        await connection.close()


async def test_unroutable_publish_fails(amqp_channel: AbstractChannel) -> None:
    orphan = await amqp_channel.declare_exchange(
        "test.orphan", ExchangeType.TOPIC, auto_delete=True
    )
    publisher = RabbitMQEventPublisher(orphan, 5)
    message = Outbox(
        aggregate_id=uuid.uuid4(),
        event_type="service_request.created",
        payload={},
    )
    message.id = uuid.uuid4()

    with pytest.raises(PublishFailed):
        await publisher.publish(message)


async def test_readiness_checks_ok_against_containers(
    redis_client: Redis, rabbitmq_url: str
) -> None:
    await RedisCheck(redis_client, 2).check()
    await RabbitMQCheck(rabbitmq_url, 5).check()
