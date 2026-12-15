"""Topología de RabbitMQ: exchanges, colas y bindings del proyecto."""

from typing import Final

from aio_pika import ExchangeType
from aio_pika.abc import AbstractChannel, AbstractExchange

from service_requests.domain.events import SERVICE_REQUEST_CREATED

EXCHANGE: Final = "service_requests"  # topic
PROCESS_QUEUE: Final = "service_requests.process"
DEAD_LETTER_EXCHANGE: Final = "service_requests.dlx"  # direct
DEAD_LETTER_QUEUE: Final = "service_requests.process.dlq"


async def declare_topology(channel: AbstractChannel) -> AbstractExchange:
    """Declara (de forma idempotente) exchanges, colas y bindings.

    Devuelve el exchange principal. La usan el relay (hoy) y el worker (día 4).
    Los argumentos deben ser idénticos en ambos: redeclarar una cola con
    argumentos distintos falla con 406 PRECONDITION_FAILED.
    """
    dlx = await channel.declare_exchange(
        DEAD_LETTER_EXCHANGE, ExchangeType.DIRECT, durable=True
    )
    dlq = await channel.declare_queue(DEAD_LETTER_QUEUE, durable=True)
    await dlq.bind(dlx, routing_key=PROCESS_QUEUE)

    exchange = await channel.declare_exchange(
        EXCHANGE, ExchangeType.TOPIC, durable=True
    )
    queue = await channel.declare_queue(
        PROCESS_QUEUE,
        durable=True,
        arguments={
            # Mensajes rechazados o expirados van al DLX con esta routing key.
            "x-dead-letter-exchange": DEAD_LETTER_EXCHANGE,
            "x-dead-letter-routing-key": PROCESS_QUEUE,
        },
    )
    await queue.bind(exchange, routing_key=SERVICE_REQUEST_CREATED)
    return exchange
