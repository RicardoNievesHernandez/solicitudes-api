"""Pruebas del caso de uso con repositorios falsos en memoria."""

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from fakes import FakeServiceRequestRepository

from service_requests.db.models import ServiceRequest
from service_requests.domain.errors import (
    RequestTypeNotAvailable,
    ServiceRequestNotFound,
)
from service_requests.domain.service_request import ServiceRequestStatus
from service_requests.services.service_requests import ServiceRequestService


async def test_create_returns_pending(
    service: ServiceRequestService, fake_requests: FakeServiceRequestRepository
) -> None:
    created = await service.create("DOCUMENT_PROCESSING", {"document_url": "x"})

    assert created.status == ServiceRequestStatus.PENDING
    assert created.type_code == "DOCUMENT_PROCESSING"
    assert created.payload == {"document_url": "x"}
    assert fake_requests.items[created.id] is created


async def test_create_unknown_type_raises(
    service: ServiceRequestService, fake_requests: FakeServiceRequestRepository
) -> None:
    with pytest.raises(RequestTypeNotAvailable) as exc_info:
        await service.create("NOPE", {})

    assert exc_info.value.code == "NOPE"
    assert exc_info.value.reason == "not_found"
    assert fake_requests.items == {}


async def test_create_inactive_type_raises(
    service: ServiceRequestService, fake_requests: FakeServiceRequestRepository
) -> None:
    with pytest.raises(RequestTypeNotAvailable) as exc_info:
        await service.create("LEGACY_IMPORT", {})

    assert exc_info.value.reason == "inactive"
    assert fake_requests.items == {}


async def test_get_missing_raises_not_found(service: ServiceRequestService) -> None:
    missing = uuid.uuid4()

    with pytest.raises(ServiceRequestNotFound) as exc_info:
        await service.get(missing)

    assert exc_info.value.service_request_id == missing


async def test_list_computes_offset_and_filters(
    service: ServiceRequestService, fake_requests: FakeServiceRequestRepository
) -> None:
    base = datetime(2026, 12, 10, tzinfo=UTC)
    for minute in range(5):
        status = (
            ServiceRequestStatus.COMPLETED
            if minute == 0
            else ServiceRequestStatus.PENDING
        )
        await fake_requests.add(
            ServiceRequest(
                type_code="DOCUMENT_PROCESSING",
                payload={"n": minute},
                status=status,
                created_at=base + timedelta(minutes=minute),
            )
        )

    page = await service.list(status=None, page=2, size=2)

    assert page.total == 5
    assert (page.page, page.size) == (2, 2)
    # Más recientes primero: la página 2 trae los minutos 2 y 1.
    assert [item.payload["n"] for item in page.items] == [2, 1]

    pending = await service.list(status=ServiceRequestStatus.PENDING, page=1, size=10)

    assert pending.total == 4
    assert all(item.status == ServiceRequestStatus.PENDING for item in pending.items)
