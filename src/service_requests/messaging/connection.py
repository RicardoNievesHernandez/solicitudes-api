"""Conexión a RabbitMQ con reintento inicial; la comparten el relay y el worker."""

import asyncio
from typing import Final

import aio_pika
import structlog
from aio_pika.abc import AbstractRobustConnection
from aio_pika.exceptions import AMQPConnectionError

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
