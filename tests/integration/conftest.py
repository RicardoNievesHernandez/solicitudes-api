"""Fixtures de integración: PostgreSQL real en un contenedor (testcontainers).

Si Docker no responde, las pruebas de integración se saltan (skip). En Windows,
si el contenedor auxiliar Ryuk falla, define `TESTCONTAINERS_RYUK_DISABLED=true`.
"""

import asyncio
from collections.abc import AsyncIterator, Iterator

import pytest
from alembic import command
from alembic_helpers import alembic_config, run_alembic
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy import URL, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from testcontainers.community.postgres import PostgresContainer

from service_requests.api.deps import get_sessionmaker, get_settings
from service_requests.config import Settings
from service_requests.db.session import create_sessionmaker
from service_requests.main import create_app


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
        await connection.execute(text("TRUNCATE service_requests, outbox"))
    await db_engine.dispose()


@pytest.fixture
def sessionmaker(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return create_sessionmaker(engine)


@pytest.fixture
async def db_client(
    settings: Settings, sessionmaker: async_sessionmaker[AsyncSession]
) -> AsyncIterator[AsyncClient]:
    """Cliente HTTP de la app real conectada al Postgres del contenedor."""
    app: FastAPI = create_app()
    app.dependency_overrides[get_settings] = lambda: settings
    app.dependency_overrides[get_sessionmaker] = lambda: sessionmaker
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as http_client:
        yield http_client
