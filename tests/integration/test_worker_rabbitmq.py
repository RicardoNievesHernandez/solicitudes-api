"""Worker de punta a punta con Postgres, Redis y RabbitMQ reales.

Los handlers son falsos (sin HTTP): aquí se prueba el consumo, el inbox, los
reintentos por la cola con TTL y la DLQ.
"""

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from functools import partial
from typing import Any

import aio_pika
import pytest
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from service_requests.cache.redis_cache import RedisServiceRequestCache, cache_key
from service_requests.db.models import Inbox, Outbox, ServiceRequest
from service_requests.domain.service_request import ServiceRequestStatus
from service_requests.messaging.consumer import ServiceRequestConsumer
from service_requests.messaging.publisher import RabbitMQEventPublisher, build_message
from service_requests.messaging.topology import (
    DEAD_LETTER_QUEUE,
    PROCESS_QUEUE,
    RETRY_EXCHANGE,
    RETRY_QUEUE,
    declare_retry_topology,
    declare_topology,
)
from service_requests.repositories.outbox import outbox_transaction
from service_requests.repositories.processing import processing_transaction
from service_requests.services.outbox_relay import OutboxRelay
from service_requests.services.processing import (
    IntegrationError,
    ProcessServiceRequest,
    RequestHandler,
)

pytestmark = pytest.mark.integration

# Mismo TTL que declara la fixture amqp_channel (otro valor daría 406).
RETRY_TTL_MS_FOR_TESTS = 200
TIMEOUT_SECONDS = 15.0
POLL_SECONDS = 0.1


class RecordingHandler:
    """Handler falso: devuelve `result` y cuenta las llamadas."""

    def __init__(self, result: dict[str, Any] | None = None) -> None:
        self.result = result if result is not None else {"ok": True}
        self.calls = 0

    async def handle(self, service_request: ServiceRequest) -> dict[str, Any]:
        self.calls += 1
        return self.result


class FailingHandler(RecordingHandler):
    """Lanza `error` las primeras `times` veces (siempre si es None)."""

    def __init__(
        self,
        error: Exception,
        *,
        times: int | None = None,
        result: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(result)
        self.error = error
        self.times = times

    async def handle(self, service_request: ServiceRequest) -> dict[str, Any]:
        self.calls += 1
        if self.times is None or self.calls <= self.times:
            raise self.error
        return self.result


async def _wait_until(condition: Callable[[], Awaitable[bool]]) -> None:
    """Consulta `condition` cada 0.1 s (estado en Postgres o en RabbitMQ)."""
    for _ in range(int(TIMEOUT_SECONDS / POLL_SECONDS)):
        if await condition():
            return
        await asyncio.sleep(POLL_SECONDS)
    raise AssertionError(f"condición no cumplida en {TIMEOUT_SECONDS} s")


async def _create_and_publish(
    db_client: AsyncClient,
    sessionmaker: async_sessionmaker[AsyncSession],
    channel: AbstractChannel,
) -> uuid.UUID:
    """Crea una solicitud con la API y publica su evento con el relay real."""
    response = await db_client.post(
        "/service-requests",
        json={"type_code": "DOCUMENT_PROCESSING", "payload": {"reference_id": 1}},
        headers={"X-Request-ID": "it-worker"},
    )
    assert response.status_code == 201
    exchange = await declare_topology(channel)
    relay = OutboxRelay(
        partial(outbox_transaction, sessionmaker),
        RabbitMQEventPublisher(exchange, 5),
        batch_size=50,
        poll_interval_seconds=1,
    )
    assert (await relay.publish_batch()).published == 1
    return uuid.UUID(response.json()["id"])


@asynccontextmanager
async def _running_worker(
    channel: AbstractChannel,
    sessionmaker: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    handler: RequestHandler,
    *,
    max_retries: int = 3,
) -> AsyncIterator[list[AbstractIncomingMessage]]:
    """Consumidor real sobre la cola principal; entrega los mensajes ya manejados.

    La fixture `amqp_channel` ya declaró la topología de reintento.
    """
    retry_exchange = await channel.get_exchange(RETRY_EXCHANGE)
    use_case = ProcessServiceRequest(
        partial(processing_transaction, sessionmaker),
        {"DOCUMENT_PROCESSING": handler},
        RedisServiceRequestCache(redis_client, 60),
        max_retries=max_retries,
    )
    consumer = ServiceRequestConsumer(
        use_case, retry_exchange, max_retries=max_retries, publish_timeout_seconds=5
    )
    handled: list[AbstractIncomingMessage] = []

    async def on_message(message: AbstractIncomingMessage) -> None:
        await consumer.handle(message)
        handled.append(message)

    queue = await channel.get_queue(PROCESS_QUEUE)
    tag = await queue.consume(on_message)
    try:
        yield handled
    finally:
        await queue.cancel(tag)


async def _status(
    sessionmaker: async_sessionmaker[AsyncSession], service_request_id: uuid.UUID
) -> ServiceRequest:
    async with sessionmaker() as session:
        service_request = await session.get(ServiceRequest, service_request_id)
        assert service_request is not None
        return service_request


async def _inbox_count(sessionmaker: async_sessionmaker[AsyncSession]) -> int:
    async with sessionmaker() as session:
        return int(await session.scalar(select(func.count()).select_from(Inbox)) or 0)


async def _message_count(channel: AbstractChannel, name: str) -> int:
    queue = await channel.declare_queue(name, passive=True)
    count = queue.declaration_result.message_count
    return int(count or 0)


def _finished(
    sessionmaker: async_sessionmaker[AsyncSession],
    service_request_id: uuid.UUID,
    status: ServiceRequestStatus,
) -> Callable[[], Awaitable[bool]]:
    async def check() -> bool:
        return (await _status(sessionmaker, service_request_id)).status == status

    return check


async def test_worker_completes_request(
    db_client: AsyncClient,
    sessionmaker: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    amqp_channel: AbstractChannel,
) -> None:
    service_request_id = await _create_and_publish(
        db_client, sessionmaker, amqp_channel
    )
    # Deja la solicitud (PENDING) en el cache: el worker debe invalidarla.
    await db_client.get(f"/service-requests/{service_request_id}")
    assert await redis_client.exists(cache_key(service_request_id)) == 1
    handler = RecordingHandler({"answer": 42})

    async with _running_worker(
        amqp_channel, sessionmaker, redis_client, handler
    ) as handled:
        await _wait_until(
            _finished(sessionmaker, service_request_id, ServiceRequestStatus.COMPLETED)
        )
        await _wait_until(lambda: _settled(handled, 1))

    service_request = await _status(sessionmaker, service_request_id)
    assert service_request.result == {"answer": 42}
    assert handler.calls == 1
    assert await _inbox_count(sessionmaker) == 1
    assert await redis_client.exists(cache_key(service_request_id)) == 0
    assert await _message_count(amqp_channel, PROCESS_QUEUE) == 0


async def _settled(handled: list[AbstractIncomingMessage], count: int) -> bool:
    return len(handled) >= count


async def _publish_twice(
    db_client: AsyncClient,
    sessionmaker: async_sessionmaker[AsyncSession],
    channel: AbstractChannel,
) -> tuple[uuid.UUID, Outbox]:
    """Crea una solicitud y deja su evento DOS veces en la cola (mismo message_id)."""
    service_request_id = await _create_and_publish(db_client, sessionmaker, channel)
    async with sessionmaker() as session:
        outbox = (await session.scalars(select(Outbox))).one()
    exchange = await declare_topology(channel)
    await exchange.publish(build_message(outbox), routing_key=outbox.event_type)
    assert await _message_count(channel, PROCESS_QUEUE) == 2
    return service_request_id, outbox


async def test_worker_processes_duplicate_once(
    db_client: AsyncClient,
    sessionmaker: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    amqp_channel: AbstractChannel,
) -> None:
    """La copia llega cuando la primera ya terminó: se omite por el inbox."""
    service_request_id, outbox = await _publish_twice(
        db_client, sessionmaker, amqp_channel
    )
    # prefetch 1: la segunda copia se entrega después del ack de la primera.
    await amqp_channel.set_qos(prefetch_count=1)
    handler = RecordingHandler()

    async with _running_worker(
        amqp_channel, sessionmaker, redis_client, handler
    ) as handled:
        await _wait_until(lambda: _settled(handled, 2))

    assert handler.calls == 1
    assert await _inbox_count(sessionmaker) == 1
    assert {m.message_id for m in handled} == {str(outbox.id)}
    assert (
        await _status(sessionmaker, service_request_id)
    ).status == ServiceRequestStatus.COMPLETED
    # Ambos mensajes con ack: nada en la cola ni en la DLQ.
    assert await _message_count(amqp_channel, PROCESS_QUEUE) == 0
    assert await _message_count(amqp_channel, DEAD_LETTER_QUEUE) == 0


async def test_worker_concurrent_duplicates_write_result_once(
    db_client: AsyncClient,
    sessionmaker: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    amqp_channel: AbstractChannel,
) -> None:
    """Las dos copias en paralelo: el handler puede correr dos veces
    (at-least-once), pero el inbox deja un solo resultado final."""
    service_request_id, _ = await _publish_twice(db_client, sessionmaker, amqp_channel)
    handler = RecordingHandler({"answer": 1})

    async with _running_worker(
        amqp_channel, sessionmaker, redis_client, handler
    ) as handled:
        await _wait_until(lambda: _settled(handled, 2))

    assert handler.calls in {1, 2}
    assert await _inbox_count(sessionmaker) == 1
    service_request = await _status(sessionmaker, service_request_id)
    assert service_request.status == ServiceRequestStatus.COMPLETED
    assert service_request.result == {"answer": 1}
    assert await _message_count(amqp_channel, PROCESS_QUEUE) == 0
    assert await _message_count(amqp_channel, DEAD_LETTER_QUEUE) == 0


async def test_worker_retries_then_dead_letters(
    db_client: AsyncClient,
    sessionmaker: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    amqp_channel: AbstractChannel,
) -> None:
    service_request_id = await _create_and_publish(
        db_client, sessionmaker, amqp_channel
    )
    async with sessionmaker() as session:
        outbox_id = (await session.scalars(select(Outbox.id))).one()
    handler = FailingHandler(IntegrationError("httpbin", "HTTP 503", retryable=True))

    async with _running_worker(
        amqp_channel, sessionmaker, redis_client, handler, max_retries=2
    ):
        await _wait_until(
            _finished(sessionmaker, service_request_id, ServiceRequestStatus.FAILED)
        )
        await _wait_until(lambda: _has_messages(amqp_channel, DEAD_LETTER_QUEUE, 1))

    assert handler.calls == 3  # 1 intento + 2 reintentos
    dlq = await amqp_channel.get_queue(DEAD_LETTER_QUEUE)
    dead = await dlq.get(timeout=5)
    assert dead is not None
    await dead.ack()
    assert dead.message_id == str(outbox_id)
    assert dead.headers["x-retry-count"] == 2
    assert "x-death" in dead.headers
    assert await _message_count(amqp_channel, RETRY_QUEUE) == 0
    service_request = await _status(sessionmaker, service_request_id)
    assert service_request.result is not None
    assert service_request.result["error"]["retry_count"] == 2
    assert await _inbox_count(sessionmaker) == 1


async def _has_messages(channel: AbstractChannel, name: str, count: int) -> bool:
    return await _message_count(channel, name) >= count


async def test_worker_recovers_after_retry(
    db_client: AsyncClient,
    sessionmaker: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    amqp_channel: AbstractChannel,
) -> None:
    service_request_id = await _create_and_publish(
        db_client, sessionmaker, amqp_channel
    )
    handler = FailingHandler(
        IntegrationError("internal", "HTTP 503", retryable=True),
        times=1,
        result={"recovered": True},
    )

    async with _running_worker(amqp_channel, sessionmaker, redis_client, handler):
        await _wait_until(
            _finished(sessionmaker, service_request_id, ServiceRequestStatus.COMPLETED)
        )

    assert handler.calls == 2
    service_request = await _status(sessionmaker, service_request_id)
    assert service_request.result == {"recovered": True}
    assert await _message_count(amqp_channel, DEAD_LETTER_QUEUE) == 0


async def test_retry_topology_is_idempotent(rabbitmq_url: str) -> None:
    connection = await aio_pika.connect(rabbitmq_url)
    try:
        for _ in range(2):
            channel = await connection.channel()
            await declare_topology(channel)
            await declare_retry_topology(channel, RETRY_TTL_MS_FOR_TESTS)

        channel = await connection.channel()
        for queue_name in (PROCESS_QUEUE, RETRY_QUEUE, DEAD_LETTER_QUEUE):
            await channel.declare_queue(queue_name, passive=True)
        await channel.get_exchange("service_requests.retry", ensure=True)
    finally:
        await connection.close()
