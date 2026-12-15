"""Fixtures de integración: PostgreSQL, Redis y RabbitMQ reales (testcontainers).

Si Docker no responde, las pruebas de integración se saltan (skip). En Windows,
si el contenedor auxiliar Ryuk falla, define `TESTCONTAINERS_RYUK_DISABLED=true`.
"""

import asyncio
import contextlib
from collections.abc import AsyncIterator, Iterator

import aio_pika
import pytest
from aio_pika.abc import AbstractChannel
from alembic import command
from alembic_helpers import alembic_config, run_alembic
from app_helpers import app_client
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy import URL, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from testcontainers.community.postgres import PostgresContainer
from testcontainers.community.redis import RedisContainer
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

from service_requests.config import Settings
from service_requests.db.session import create_sessionmaker
from service_requests.messaging.topology import (
    DEAD_LETTER_QUEUE,
    PROCESS_QUEUE,
    RETRY_QUEUE,
    declare_retry_topology,
    declare_topology,
)

# TTL de la cola de reintento en las pruebas. Debe ser el MISMO en toda la
# sesión: redeclarar la cola con otro valor falla con 406 PRECONDITION_FAILED.
RETRY_TTL_MS_FOR_TESTS = 200


async def _upgrade_head(url: URL) -> None:
    engine = create_async_engine(url)
    try:
        async with engine.begin() as connection:
            await run_alembic(connection, alembic_config(), command.upgrade, "head")
    finally:
        await engine.dispose()


@pytest.fixture(scope="session")
def postgres_url() -> Iterator[URL]:
    """Arranca Postgres 16 una vez por sesión de pruebas y aplica las migraciones."""
    container = PostgresContainer(
        "postgres:16", username="test", password="test", dbname="test"
    )
    try:
        container.start()
    except Exception as exc:
        pytest.skip(f"Docker no disponible: {exc}")
    try:
        url = URL.create(
            "postgresql+asyncpg",
            username=container.username,
            password=container.password,
            host=container.get_container_host_ip(),
            port=int(container.get_exposed_port(5432)),
            database=container.dbname,
        )
        # Fixture síncrona de sesión: no hay event loop corriendo.
        asyncio.run(_upgrade_head(url))
        yield url
    finally:
        container.stop()


@pytest.fixture
async def engine(postgres_url: URL) -> AsyncIterator[AsyncEngine]:
    """Engine por prueba; al terminar deja las tablas de negocio vacías."""
    db_engine = create_async_engine(postgres_url)
    yield db_engine
    async with db_engine.begin() as connection:
        await connection.execute(text("TRUNCATE service_requests, outbox, inbox"))
    await db_engine.dispose()


@pytest.fixture
def sessionmaker(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return create_sessionmaker(engine)


def _stop_quietly(container: DockerContainer) -> None:
    """Si el arranque falló a medias (p. ej. timeout), no deja el contenedor vivo."""
    with contextlib.suppress(Exception):
        container.stop()


@pytest.fixture(scope="session")
def redis_url() -> Iterator[str]:
    """Arranca Redis 7 una vez por sesión de pruebas."""
    container = RedisContainer("redis:7")
    try:
        container.start()
    except Exception as exc:
        _stop_quietly(container)
        pytest.skip(f"Docker no disponible: {exc}")
    try:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(6379)
        yield f"redis://{host}:{port}/0"
    finally:
        container.stop()


@pytest.fixture
async def redis_client(redis_url: str) -> AsyncIterator[Redis]:
    """Cliente por prueba; al terminar deja Redis vacío."""
    client = Redis.from_url(redis_url, socket_timeout=2, socket_connect_timeout=2)
    yield client
    await client.flushdb()
    await client.aclose()


@pytest.fixture(scope="session")
def rabbitmq_url() -> Iterator[str]:
    """Arranca RabbitMQ 4 una vez por sesión de pruebas.

    Suele tardar 10-20 s; en una máquina cargada, más de un minuto (el primer
    arranque habilita los feature flags).
    """
    container = (
        DockerContainer("rabbitmq:4-management")
        .with_env("RABBITMQ_DEFAULT_USER", "test")
        .with_env("RABBITMQ_DEFAULT_PASS", "test")
        .with_exposed_ports(5672)
        .waiting_for(
            LogMessageWaitStrategy("Server startup complete").with_startup_timeout(120)
        )
    )
    try:
        container.start()
    except Exception as exc:
        _stop_quietly(container)
        pytest.skip(f"Docker no disponible: {exc}")
    try:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(5672)
        yield f"amqp://test:test@{host}:{port}/%2F"
    finally:
        container.stop()


@pytest.fixture
async def amqp_channel(rabbitmq_url: str) -> AsyncIterator[AbstractChannel]:
    """Canal con confirms y topología completa (incluido el reintento).

    Vacía la cola principal, la de reintento y la DLQ al empezar y al terminar.
    """
    connection = await aio_pika.connect(rabbitmq_url)
    channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
    await declare_topology(channel)
    await declare_retry_topology(channel, RETRY_TTL_MS_FOR_TESTS)
    queues = [
        await channel.declare_queue(name, passive=True)
        for name in (PROCESS_QUEUE, RETRY_QUEUE, DEAD_LETTER_QUEUE)
    ]
    for queue in queues:
        await queue.purge()
    yield channel
    for queue in queues:
        await queue.purge()
    await connection.close()


@pytest.fixture
async def db_client(
    settings: Settings,
    sessionmaker: async_sessionmaker[AsyncSession],
    redis_client: Redis,
) -> AsyncIterator[AsyncClient]:
    """Cliente HTTP de la app real con el Postgres y el Redis de los contenedores."""
    async with app_client(settings, sessionmaker, redis_client) as http_client:
        yield http_client
