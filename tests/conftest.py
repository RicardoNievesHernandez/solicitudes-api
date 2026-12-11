"""Fixtures compartidas por las pruebas."""

from collections.abc import AsyncIterator, Iterator

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from service_requests.api.deps import get_settings
from service_requests.config import Settings
from service_requests.main import create_app


@pytest.fixture
def settings() -> Settings:
    # Sin `.env`: las pruebas no dependen de la configuración local del autor.
    return Settings(_env_file=None)


@pytest.fixture
def app(settings: Settings) -> Iterator[FastAPI]:
    application = create_app()
    application.dependency_overrides[get_settings] = lambda: settings
    yield application
    application.dependency_overrides.clear()


@pytest.fixture
async def client(app: FastAPI) -> AsyncIterator[AsyncClient]:
    # ASGITransport no ejecuta el lifespan (no se crea el engine): las pruebas
    # sustituyen las dependencias que lo usan con `app.dependency_overrides`.
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as http_client:
        yield http_client
