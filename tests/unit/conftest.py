"""Fixtures unitarias: servicio sobre implementaciones falsas (sin Docker)."""

from collections.abc import AsyncIterator

import pytest
from fakes import (
    FakeOutboxRepository,
    FakeRequestTypeRepository,
    FakeServiceRequestCache,
    FakeServiceRequestRepository,
    seed_request_types,
)
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from service_requests.api.deps import get_service_request_service
from service_requests.services.service_requests import ServiceRequestService


@pytest.fixture
def fake_requests() -> FakeServiceRequestRepository:
    return FakeServiceRequestRepository()


@pytest.fixture
def fake_types() -> FakeRequestTypeRepository:
    return FakeRequestTypeRepository(seed_request_types())


@pytest.fixture
def fake_outbox() -> FakeOutboxRepository:
    return FakeOutboxRepository()


@pytest.fixture
def fake_cache() -> FakeServiceRequestCache:
    return FakeServiceRequestCache()


@pytest.fixture
def service(
    fake_requests: FakeServiceRequestRepository,
    fake_types: FakeRequestTypeRepository,
    fake_outbox: FakeOutboxRepository,
    fake_cache: FakeServiceRequestCache,
) -> ServiceRequestService:
    return ServiceRequestService(fake_requests, fake_types, fake_outbox, fake_cache)


@pytest.fixture
async def api_client(
    app: FastAPI, service: ServiceRequestService
) -> AsyncIterator[AsyncClient]:
    """Cliente HTTP con el servicio armado sobre repositorios falsos."""
    app.dependency_overrides[get_service_request_service] = lambda: service
    # raise_app_exceptions=False: el 500 se devuelve como respuesta en lugar de
    # re-lanzarse en la prueba.
    async with AsyncClient(
        transport=ASGITransport(app=app, raise_app_exceptions=False),
        base_url="http://test",
    ) as http_client:
        yield http_client
