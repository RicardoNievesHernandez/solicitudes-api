"""Fixtures compartidas por las pruebas."""

from collections.abc import AsyncIterator, Iterator

import httpx
import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from service_requests.api.deps import get_settings
from service_requests.config import Settings
from service_requests.main import create_app


async def _blocked_request(
    self: httpx.AsyncHTTPTransport, request: httpx.Request
) -> httpx.Response:
    raise RuntimeError(f"red real bloqueada en pruebas: {request.url}")


@pytest.fixture(autouse=True)
def block_real_network(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ninguna prueba sale a internet: el transporte HTTP real de httpx falla.

    `ASGITransport` y `MockTransport` no pasan por `AsyncHTTPTransport`, así que
    siguen funcionando.
    """
    monkeypatch.setattr(
        httpx.AsyncHTTPTransport, "handle_async_request", _blocked_request
    )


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
