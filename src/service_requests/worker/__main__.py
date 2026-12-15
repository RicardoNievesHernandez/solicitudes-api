"""Proceso worker: `uv run python -m service_requests.worker`.

Arma el caso de uso `ProcessServiceRequest` con las implementaciones reales
(Postgres, Redis, httpx y RabbitMQ), consume `service_requests.process` y corre
hasta recibir SIGTERM/SIGINT (o Ctrl+C en Windows).
"""

import asyncio
import contextlib
import signal
from functools import partial
from typing import Final

import httpx
import structlog
from aio_pika.abc import AbstractIncomingMessage

from service_requests.cache.redis_cache import (
    RedisServiceRequestCache,
    create_redis_client,
)
from service_requests.config import Settings
from service_requests.db.session import create_engine, create_sessionmaker
from service_requests.integrations.circuit_breaker import CircuitBreaker
from service_requests.integrations.external import HttpbinClient, JsonPlaceholderClient
from service_requests.integrations.http import JsonHttpClient, create_http_client
from service_requests.integrations.internal import InternalApiClient
from service_requests.messaging.connection import connect_with_backoff
from service_requests.messaging.consumer import ServiceRequestConsumer
from service_requests.messaging.topology import (
    PROCESS_QUEUE,
    declare_retry_topology,
    declare_topology,
)
from service_requests.observability import configure_logging
from service_requests.repositories.processing import processing_transaction
from service_requests.services.processing import ProcessServiceRequest
from service_requests.worker.handlers import build_handlers

# Tiempo que espera, al apagarse, a que terminen los mensajes en curso. Lo que
# no termine queda sin ack y RabbitMQ lo reentrega.
SHUTDOWN_GRACE_SECONDS: Final = 30.0

logger = structlog.stdlib.get_logger(__name__)


def _build_client[C: JsonHttpClient](
    client_class: type[C],
    api: str,
    http_client: httpx.AsyncClient,
    settings: Settings,
) -> C:
    """Un cliente por API, con su propio circuit breaker."""
    breaker = CircuitBreaker(
        api,
        failure_threshold=settings.circuit_breaker_failure_threshold,
        recovery_seconds=settings.circuit_breaker_recovery_seconds,
    )
    return client_class(
        api,
        http_client,
        breaker,
        attempts=settings.http_retry_attempts,
        backoff_seconds=settings.http_retry_backoff_seconds,
    )


async def run(settings: Settings, stop: asyncio.Event) -> None:
    """Conecta, declara la topología y consume hasta que llegue `stop`."""
    engine = create_engine(settings)
    sessionmaker = create_sessionmaker(engine)
    redis = create_redis_client(settings)
    http_clients = {
        "jsonplaceholder": create_http_client(
            settings.jsonplaceholder_base_url, settings
        ),
        "httpbin": create_http_client(settings.httpbin_base_url, settings),
        "internal": create_http_client(settings.internal_api_base_url, settings),
    }
    handlers = build_handlers(
        _build_client(
            JsonPlaceholderClient,
            "jsonplaceholder",
            http_clients["jsonplaceholder"],
            settings,
        ),
        _build_client(HttpbinClient, "httpbin", http_clients["httpbin"], settings),
        _build_client(
            InternalApiClient, "internal", http_clients["internal"], settings
        ),
    )
    in_flight: set[asyncio.Task[None]] = set()
    connection = await connect_with_backoff(settings.rabbitmq_url, stop)
    try:
        if connection is None:
            return
        # Mismo canal para consumir y para publicar los reintentos (con confirms).
        channel = await connection.channel(
            publisher_confirms=True, on_return_raises=True
        )
        # RabbitMQ nunca entrega más mensajes sin ack que este número: es
        # también la concurrencia del worker.
        await channel.set_qos(prefetch_count=settings.worker_prefetch_count)
        await declare_topology(channel)
        retry_exchange = await declare_retry_topology(channel, settings.retry_delay_ms)
        queue = await channel.get_queue(PROCESS_QUEUE)

        use_case = ProcessServiceRequest(
            partial(processing_transaction, sessionmaker),
            handlers,
            RedisServiceRequestCache(redis, settings.cache_ttl_seconds),
            max_retries=settings.max_retries,
        )
        consumer = ServiceRequestConsumer(
            use_case,
            retry_exchange,
            max_retries=settings.max_retries,
            publish_timeout_seconds=settings.rabbitmq_publish_timeout_seconds,
        )

        async def on_message(message: AbstractIncomingMessage) -> None:
            # Una tarea por mensaje (acotadas por el prefetch); se guardan para
            # esperarlas al apagar.
            task = asyncio.create_task(consumer.handle(message))
            in_flight.add(task)
            task.add_done_callback(in_flight.discard)

        consumer_tag = await queue.consume(on_message)  # no_ack=False: ack manual
        logger.info(
            "worker_started",
            prefetch_count=settings.worker_prefetch_count,
            max_retries=settings.max_retries,
            retry_delay_seconds=settings.retry_delay_seconds,
        )
        await stop.wait()

        # Apagado limpio: deja de recibir y espera los mensajes en curso.
        await queue.cancel(consumer_tag)
        if in_flight:
            logger.info("worker_draining", in_flight=len(in_flight))
            _, pending = await asyncio.wait(in_flight, timeout=SHUTDOWN_GRACE_SECONDS)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
    finally:
        if connection is not None:
            await connection.close()
        for http_client in http_clients.values():
            await http_client.aclose()
        await redis.aclose()
        await engine.dispose()
        logger.info("worker_stopped")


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
    # conexiones y registra worker_stopped) y re-lanza KeyboardInterrupt.
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(_main_async(settings))


if __name__ == "__main__":
    main()
