"""Pruebas del caso de uso con repositorios falsos en memoria."""

import logging
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from fakes import (
    FakeOutboxRepository,
    FakeServiceRequestCache,
    FakeServiceRequestRepository,
)

from service_requests.db.models import ServiceRequest
from service_requests.domain.errors import (
    RequestTypeNotAvailable,
    ServiceRequestNotFound,
)
from service_requests.domain.service_request import ServiceRequestStatus
from service_requests.schemas.service_requests import ServiceRequestRead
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


# --- Outbox ---


async def test_create_adds_outbox_event(
    service: ServiceRequestService, fake_outbox: FakeOutboxRepository
) -> None:
    created = await service.create(
        "DOCUMENT_PROCESSING", {"document_url": "x"}, request_id="req-1"
    )

    assert len(fake_outbox.messages) == 1
    event = fake_outbox.messages[0]
    assert event.aggregate_id == created.id
    assert event.event_type == "service_request.created"
    assert event.payload == {
        "service_request_id": str(created.id),
        "type_code": "DOCUMENT_PROCESSING",
    }
    assert event.request_id == "req-1"
    assert event.published_at is None


async def test_create_without_request_id(
    service: ServiceRequestService, fake_outbox: FakeOutboxRepository
) -> None:
    await service.create("DOCUMENT_PROCESSING", {})

    assert fake_outbox.messages[0].request_id is None


@pytest.mark.parametrize("type_code", ["NOPE", "LEGACY_IMPORT"])
async def test_create_invalid_type_adds_no_event(
    service: ServiceRequestService, fake_outbox: FakeOutboxRepository, type_code: str
) -> None:
    with pytest.raises(RequestTypeNotAvailable):
        await service.create(type_code, {})

    assert fake_outbox.messages == []


# --- Cache-aside ---


def _warnings(caplog: pytest.LogCaptureFixture, event: str) -> list[logging.LogRecord]:
    return [
        record
        for record in caplog.records
        if record.levelno == logging.WARNING and record.getMessage() == event
    ]


async def test_get_cached_miss_then_hit(
    service: ServiceRequestService,
    fake_requests: FakeServiceRequestRepository,
    fake_cache: FakeServiceRequestCache,
) -> None:
    created = await service.create("DOCUMENT_PROCESSING", {"k": "v"})

    first = await service.get_cached(created.id)

    assert first.cache_status == "MISS"
    assert fake_cache.sets == 1
    # Sin la fila en el repositorio, el segundo resultado solo puede venir del cache.
    fake_requests.items.clear()

    second = await service.get_cached(created.id)

    assert second.cache_status == "HIT"
    assert second.service_request == first.service_request
    assert second.service_request == ServiceRequestRead.model_validate(created)


async def test_get_cached_bypass_when_get_fails(
    service: ServiceRequestService,
    fake_cache: FakeServiceRequestCache,
    caplog: pytest.LogCaptureFixture,
) -> None:
    created = await service.create("DOCUMENT_PROCESSING", {})
    fake_cache.fail_get = True

    result = await service.get_cached(created.id)

    assert result.cache_status == "BYPASS"
    assert result.service_request.id == created.id
    assert fake_cache.sets == 0
    [warning] = _warnings(caplog, "cache_unavailable")
    assert vars(warning)["operation"] == "get"
    assert vars(warning)["service_request_id"] == str(created.id)
    assert vars(warning)["error"] == "TimeoutError"


async def test_get_cached_bypass_when_set_fails(
    service: ServiceRequestService,
    fake_cache: FakeServiceRequestCache,
    caplog: pytest.LogCaptureFixture,
) -> None:
    created = await service.create("DOCUMENT_PROCESSING", {})
    fake_cache.fail_set = True

    result = await service.get_cached(created.id)

    assert result.cache_status == "BYPASS"
    assert result.service_request.id == created.id
    [warning] = _warnings(caplog, "cache_unavailable")
    assert vars(warning)["operation"] == "set"


async def test_get_cached_not_found_is_not_cached(
    service: ServiceRequestService, fake_cache: FakeServiceRequestCache
) -> None:
    with pytest.raises(ServiceRequestNotFound):
        await service.get_cached(uuid.uuid4())

    assert fake_cache.sets == 0
