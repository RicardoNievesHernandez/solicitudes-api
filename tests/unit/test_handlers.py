"""Handlers por tipo de solicitud con APIs falsas (sin HTTP)."""

from typing import Any

import pytest
from fakes import make_service_request, seed_request_types

from service_requests.db.models import ServiceRequest
from service_requests.services.processing import IntegrationError
from service_requests.worker.handlers import (
    DataEnrichmentHandler,
    DocumentProcessingHandler,
    OrderProcessingHandler,
    build_handlers,
)

USER = {
    "id": 1,
    "name": "Leanne Graham",
    "email": "leanne@example.com",
    "company": {"name": "Romaguera-Crona"},
    "phone": "no se guarda",
}


class FakePlaceholder:
    def __init__(self) -> None:
        self.calls: list[tuple[str, int]] = []

    async def get_post(self, post_id: int) -> dict[str, Any]:
        self.calls.append(("post", post_id))
        return {"id": post_id, "title": f"post {post_id}", "body": "..."}

    async def get_user(self, user_id: int) -> dict[str, Any]:
        self.calls.append(("user", user_id))
        return {**USER, "id": user_id}


class FakeFaults:
    def __init__(self) -> None:
        self.calls: list[tuple[str, int]] = []

    async def status(self, code: int) -> None:
        self.calls.append(("status", code))

    async def delay(self, seconds: int) -> None:
        self.calls.append(("delay", seconds))


class FakeInternal:
    def __init__(self) -> None:
        self.calls: list[ServiceRequest] = []

    async def process(self, service_request: ServiceRequest) -> dict[str, Any]:
        self.calls.append(service_request)
        return {"accepted": True}


async def test_document_handler_result() -> None:
    placeholder, internal = FakePlaceholder(), FakeInternal()
    handler = DocumentProcessingHandler(internal, placeholder)

    result = await handler.handle(make_service_request(payload={"reference_id": 3}))

    assert result == {
        "internal": {"accepted": True},
        "reference": {"id": 3, "title": "post 3"},
    }
    assert placeholder.calls == [("post", 3)]
    assert len(internal.calls) == 1


async def test_order_handler_result() -> None:
    placeholder, internal = FakePlaceholder(), FakeInternal()
    handler = OrderProcessingHandler(placeholder, internal)

    result = await handler.handle(make_service_request("ORDER_PROCESSING"))

    assert result == {
        "customer": {"id": 1, "name": "Leanne Graham", "email": "leanne@example.com"},
        "internal": {"accepted": True},
    }
    assert placeholder.calls == [("user", 1)]  # customer_id por defecto


async def test_data_enrichment_handler_result() -> None:
    placeholder, faults = FakePlaceholder(), FakeFaults()
    handler = DataEnrichmentHandler(placeholder, faults)

    result = await handler.handle(
        make_service_request("DATA_ENRICHMENT", payload={"user_id": 2})
    )

    assert result == {
        "user": {
            "id": 2,
            "name": "Leanne Graham",
            "email": "leanne@example.com",
            "company": "Romaguera-Crona",
        },
        "simulated": None,
    }
    assert faults.calls == []


async def test_data_enrichment_simulations() -> None:
    placeholder, faults = FakePlaceholder(), FakeFaults()
    handler = DataEnrichmentHandler(placeholder, faults)

    result = await handler.handle(
        make_service_request(
            "DATA_ENRICHMENT",
            payload={"simulate_status": 204, "simulate_delay_seconds": 2},
        )
    )

    assert faults.calls == [("status", 204), ("delay", 2)]
    assert result["simulated"] == {"status": 204, "delay_seconds": 2}


@pytest.mark.parametrize(
    "payload",
    [
        {"simulate_delay_seconds": 11},
        {"simulate_status": 99},
        {"simulate_status": "503"},
        {"user_id": "uno"},
        {"user_id": 0},
        {"user_id": True},
    ],
)
async def test_data_enrichment_invalid_payload_is_permanent(
    payload: dict[str, Any],
) -> None:
    placeholder, faults = FakePlaceholder(), FakeFaults()
    handler = DataEnrichmentHandler(placeholder, faults)

    with pytest.raises(IntegrationError) as exc_info:
        await handler.handle(make_service_request("DATA_ENRICHMENT", payload=payload))

    assert exc_info.value.retryable is False
    assert exc_info.value.api == "payload"
    # Un payload inválido no gasta llamadas HTTP.
    assert placeholder.calls == []
    assert faults.calls == []


def test_build_handlers_covers_active_types() -> None:
    active = {code for code, t in seed_request_types().items() if t.is_active}

    handlers = build_handlers(FakePlaceholder(), FakeFaults(), FakeInternal())

    assert set(handlers) == active
