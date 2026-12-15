"""Proceso outbox relay: `uv run python -m service_requests.messaging.outbox_relay`.

Arma el caso de uso `OutboxRelay` con las implementaciones reales (Postgres y
RabbitMQ) y lo corre hasta recibir SIGTERM/SIGINT (o Ctrl+C en Windows).
"""

import asyncio
import contextlib
import signal
from functools import partial

import structlog

from service_requests.config import Settings
from service_requests.db.session import create_engine, create_sessionmaker
from service_requests.messaging.connection import connect_with_backoff
from service_requests.messaging.publisher import RabbitMQEventPublisher
from service_requests.messaging.topology import declare_topology
from service_requests.observability import configure_logging
from service_requests.repositories.outbox import outbox_transaction
from service_requests.services.outbox_relay import OutboxRelay

logger = structlog.stdlib.get_logger(__name__)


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
