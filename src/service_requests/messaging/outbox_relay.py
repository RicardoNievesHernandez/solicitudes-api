"""Proceso outbox relay: `uv run python -m service_requests.messaging.outbox_relay`.

Arma el caso de uso `OutboxRelay` con las implementaciones reales (Postgres y
RabbitMQ) y lo corre hasta recibir SIGTERM/SIGINT (o Ctrl+C en Windows).
"""

import asyncio
import contextlib
import signal
from functools import partial
from typing import Final

import aio_pika
import structlog
from aio_pika.abc import AbstractRobustConnection
from aio_pika.exceptions import AMQPConnectionError

from service_requests.config import Settings
from service_requests.db.session import create_engine, create_sessionmaker
from service_requests.messaging.publisher import RabbitMQEventPublisher
from service_requests.messaging.topology import declare_topology
from service_requests.observability import configure_logging
from service_requests.repositories.outbox import outbox_transaction
from service_requests.services.outbox_relay import OutboxRelay

RECONNECT_INITIAL_SECONDS: Final = 1.0
RECONNECT_MAX_SECONDS: Final = 30.0
CONNECT_TIMEOUT_SECONDS: Final = 10.0

logger = structlog.stdlib.get_logger(__name__)


async def connect_with_backoff(
    url: str, stop: asyncio.Event
) -> AbstractRobustConnection | None:
    """Primera conexión con backoff exponencial (1, 2, 4… hasta 30 s).

    `connect_robust` reconecta solo DESPUÉS de una primera conexión exitosa;
    antes de eso el reintento es nuestro. Devuelve None si llega `stop`
    mientras espera.
    """
    delay = RECONNECT_INITIAL_SECONDS
    while not stop.is_set():
        try:
            return await aio_pika.connect_robust(url, timeout=CONNECT_TIMEOUT_SECONDS)
        except (AMQPConnectionError, OSError, TimeoutError) as exc:
            logger.warning(
                "rabbitmq_connect_failed",
                error=type(exc).__name__,
                retry_in_seconds=delay,
            )
        try:
            async with asyncio.timeout(delay):
                await stop.wait()
        except TimeoutError:
            pass
        delay = min(delay * 2, RECONNECT_MAX_SECONDS)
    return None


async def run(settings: Settings, stop: asyncio.Event) -> None:
    """Conecta, declara la topología y publica el outbox hasta que llegue `stop`."""
    engine = create_engine(settings)
    sessionmaker = create_sessionmaker(engine)
    connection = await connect_with_backoff(settings.rabbitmq_url, stop)
    try:
        if connection is None:
            return
        # publisher_confirms: cada publish espera el ack del broker.
        # on_return_raises: un mensaje sin cola enlazada lanza PublishError.
        channel = await connection.channel(
            publisher_confirms=True, on_return_raises=True
        )
        exchange = await declare_topology(channel)
        relay = OutboxRelay(
            partial(outbox_transaction, sessionmaker),
            RabbitMQEventPublisher(exchange, settings.rabbitmq_publish_timeout_seconds),
            batch_size=settings.outbox_batch_size,
            poll_interval_seconds=settings.outbox_poll_interval_seconds,
        )
        logger.info(
            "outbox_relay_started",
            batch_size=settings.outbox_batch_size,
            poll_interval_seconds=settings.outbox_poll_interval_seconds,
        )
        await relay.run(stop)
    finally:
        if connection is not None:
            await connection.close()
        await engine.dispose()
        logger.info("outbox_relay_stopped")


async def _main_async(settings: Settings) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        # POSIX. En Windows no existe: Ctrl+C llega como KeyboardInterrupt.
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)
    await run(settings, stop)


def main() -> None:
    settings = Settings()
    configure_logging(settings.log_level)
    # Ctrl+C en Windows: asyncio.run cancela la tarea, corre los finally (cierra
    # conexiones y registra outbox_relay_stopped) y re-lanza KeyboardInterrupt.
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(_main_async(settings))


if __name__ == "__main__":
    main()
