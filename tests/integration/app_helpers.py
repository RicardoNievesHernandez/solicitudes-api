"""Helper para armar un cliente HTTP de la app real en las pruebas de integración."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from service_requests.api.deps import get_redis, get_sessionmaker, get_settings
from service_requests.config import Settings
from service_requests.main import create_app


@asynccontextmanager
async def app_client(
    settings: Settings,
    sessionmaker: async_sessionmaker[AsyncSession],
    redis: Redis,
    *,
    raise_app_exceptions: bool = True,
) -> AsyncIterator[AsyncClient]:
    """Cliente HTTP de la app real con el Postgres y el Redis indicados."""
    app: FastAPI = create_app()
    app.dependency_overrides[get_settings] = lambda: settings
    app.dependency_overrides[get_sessionmaker] = lambda: sessionmaker
    app.dependency_overrides[get_redis] = lambda: redis
    async with AsyncClient(
        transport=ASGITransport(app=app, raise_app_exceptions=raise_app_exceptions),
        base_url="http://test",
    ) as http_client:
        yield http_client
