"""Topología de RabbitMQ: exchanges, colas y bindings del proyecto."""

from typing import Final

from aio_pika import ExchangeType
from aio_pika.abc import AbstractChannel, AbstractExchange

from service_requests.domain.events import SERVICE_REQUEST_CREATED

EXCHANGE: Final = "service_requests"  # topic
PROCESS_QUEUE: Final = "service_requests.process"
DEAD_LETTER_EXCHANGE: Final = "service_requests.dlx"  # direct
DEAD_LETTER_QUEUE: Final = "service_requests.process.dlq"
RETRY_EXCHANGE: Final = "service_requests.retry"  # direct
RETRY_QUEUE: Final = "service_requests.process.retry"


async def declare_topology(channel: AbstractChannel) -> AbstractExchange:
    """Declara (de forma idempotente) exchanges, colas y bindings.

    Devuelve el exchange principal. La usan el relay y el worker.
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


async def declare_retry_topology(
    channel: AbstractChannel, delay_ms: int
) -> AbstractExchange:
    """Declara la ruta de reintento (idempotente). Devuelve el exchange de reintento.

    - worker --(rk service_requests.process.retry)--> service_requests.retry
      --> cola service_requests.process.retry (TTL = delay_ms)
    - al expirar: DLX service_requests.retry, rk service_requests.process
      --> cola principal

    Se llama DESPUÉS de `declare_topology` (necesita la cola principal). Solo la
    usa el worker. Cambiar `delay_ms` con la cola ya creada falla con
    406 PRECONDITION_FAILED: hay que borrar la cola de reintento.
    """
    retry_exchange = await channel.declare_exchange(
        RETRY_EXCHANGE, ExchangeType.DIRECT, durable=True
    )
    retry_queue = await channel.declare_queue(
        RETRY_QUEUE,
        durable=True,
        arguments={
            # Cada mensaje espera `delay_ms` y luego "muere" hacia el exchange
            # de reintento, que lo devuelve a la cola principal.
            "x-message-ttl": delay_ms,
            "x-dead-letter-exchange": RETRY_EXCHANGE,
            "x-dead-letter-routing-key": PROCESS_QUEUE,
        },
    )
    await retry_queue.bind(retry_exchange, routing_key=RETRY_QUEUE)
    # passive: solo obtiene la cola principal, sin redeclarar sus argumentos.
    # Un binding nuevo no es un argumento de la cola: no hay 406.
    process_queue = await channel.declare_queue(PROCESS_QUEUE, passive=True)
    await process_queue.bind(retry_exchange, routing_key=PROCESS_QUEUE)
    return retry_exchange
