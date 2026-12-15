"""Consumidor AMQP: parseo, mensaje de reintento y enrutamiento ack/retry/DLQ."""

import json
import uuid
from typing import Any, cast

import pytest
import structlog
from aio_pika import DeliveryMode
from aio_pika.abc import AbstractExchange, AbstractIncomingMessage, HeadersType
from aio_pika.exceptions import ChannelInvalidStateError
from fakes import FakeIncomingMessage, RecordingExchange

from service_requests.messaging import consumer as consumer_module
from service_requests.messaging.consumer import (
    InvalidMessage,
    ServiceRequestConsumer,
    build_retry_message,
    parse_message,
    retry_count,
)
from service_requests.services.processing import Outcome, ProcessingMessage

SERVICE_REQUEST_ID = uuid.uuid4()
VALID_BODY = json.dumps(
    {"service_request_id": str(SERVICE_REQUEST_ID), "type_code": "X"}
).encode()


def _incoming(message: FakeIncomingMessage) -> AbstractIncomingMessage:
    return cast(AbstractIncomingMessage, message)


class StubUseCase:
    """Caso de uso falso: devuelve `outcome` o lanza `error`; guarda el contexto."""

    def __init__(
        self, outcome: Outcome = Outcome.ACK, error: Exception | None = None
    ) -> None:
        self.outcome = outcome
        self.error = error
        self.calls: list[ProcessingMessage] = []
        self.log_context: dict[str, Any] = {}

    async def execute(self, message: ProcessingMessage) -> Outcome:
        self.calls.append(message)
        self.log_context = structlog.contextvars.get_contextvars()
        if self.error is not None:
            raise self.error
        return self.outcome


def _consumer(
    use_case: StubUseCase,
    exchange: RecordingExchange | None = None,
    *,
    max_retries: int = 3,
) -> ServiceRequestConsumer:
    return ServiceRequestConsumer(
        use_case,
        cast(AbstractExchange, exchange or RecordingExchange()),
        max_retries=max_retries,
        publish_timeout_seconds=5,
    )


def test_parse_message_valid() -> None:
    message = FakeIncomingMessage(
        VALID_BODY, message_id="m-1", correlation_id="r-1", headers={"x-retry-count": 2}
    )

    assert parse_message(_incoming(message)) == ProcessingMessage(
        message_id="m-1",
        service_request_id=SERVICE_REQUEST_ID,
        retry_count=2,
        correlation_id="r-1",
    )


@pytest.mark.parametrize(
    ("body", "message_id"),
    [
        (VALID_BODY, None),
        (b"no es json", "m-1"),
        (b'{"type_code": "X"}', "m-1"),
        (b'{"service_request_id": "no-uuid"}', "m-1"),
        (b"[1, 2]", "m-1"),
    ],
    ids=["sin-message-id", "no-json", "sin-id", "uuid-invalido", "no-objeto"],
)
def test_parse_message_invalid(body: bytes, message_id: str | None) -> None:
    with pytest.raises(InvalidMessage):
        parse_message(_incoming(FakeIncomingMessage(body, message_id=message_id)))


@pytest.mark.parametrize(
    ("headers", "expected"),
    [
        ({}, 0),
        ({"x-retry-count": 2}, 2),
        ({"x-retry-count": "x"}, 0),
        ({"x-retry-count": -1}, 0),
    ],
)
def test_retry_count_header(headers: HeadersType, expected: int) -> None:
    message = FakeIncomingMessage(VALID_BODY, headers=headers)

    assert retry_count(_incoming(message)) == expected


def test_build_retry_message() -> None:
    original = FakeIncomingMessage(
        VALID_BODY,
        message_id="m-1",
        correlation_id="r-1",
        headers={
            "event_type": "service_request.created",
            "x-request-id": "r-1",
            "x-retry-count": 1,
            "x-death": [],
            "x-first-death-queue": "service_requests.process.retry",
            "x-last-death-reason": "expired",
        },
    )

    retry = build_retry_message(_incoming(original), 2)

    assert retry.body == VALID_BODY
    assert retry.message_id == "m-1"
    assert retry.correlation_id == "r-1"
    assert retry.type == "service_request.created"
    assert retry.content_type == "application/json"
    assert retry.delivery_mode == DeliveryMode.PERSISTENT
    assert retry.headers == {
        "event_type": "service_request.created",
        "x-request-id": "r-1",
        "x-retry-count": 2,
    }


async def test_consumer_ack_on_completed() -> None:
    message = FakeIncomingMessage(VALID_BODY)
    exchange = RecordingExchange()

    await _consumer(StubUseCase(Outcome.ACK), exchange).handle(_incoming(message))

    assert message.acks == 1
    assert exchange.published == []


async def test_consumer_retry_publishes_then_acks() -> None:
    message = FakeIncomingMessage(VALID_BODY, headers={"x-retry-count": 1})
    exchange = RecordingExchange()

    await _consumer(StubUseCase(Outcome.RETRY), exchange).handle(_incoming(message))

    [(published, routing_key, mandatory, timeout)] = exchange.published
    assert routing_key == "service_requests.process.retry"
    assert mandatory is True
    assert timeout == 5
    assert published.headers["x-retry-count"] == 2
    assert message.acks == 1
    assert message.nacks == []


async def test_consumer_retry_publish_failure_nacks() -> None:
    message = FakeIncomingMessage(VALID_BODY)
    exchange = RecordingExchange(error=TimeoutError())

    await _consumer(StubUseCase(Outcome.RETRY), exchange).handle(_incoming(message))

    assert message.nacks == [True]
    assert message.acks == 0


async def test_consumer_dead_letter_rejects() -> None:
    message = FakeIncomingMessage(VALID_BODY)

    await _consumer(StubUseCase(Outcome.DEAD_LETTER)).handle(_incoming(message))

    assert message.rejects == [False]
    assert message.acks == 0


async def test_consumer_invalid_message_rejects() -> None:
    message = FakeIncomingMessage(b"no es json")
    use_case = StubUseCase()

    await _consumer(use_case).handle(_incoming(message))

    assert message.rejects == [False]
    assert use_case.calls == []


@pytest.mark.parametrize(("count", "retried"), [(2, True), (3, False)])
async def test_consumer_use_case_exception(count: int, retried: bool) -> None:
    message = FakeIncomingMessage(VALID_BODY, headers={"x-retry-count": count})
    exchange = RecordingExchange()
    use_case = StubUseCase(error=ConnectionError("postgres down"))

    await _consumer(use_case, exchange, max_retries=3).handle(_incoming(message))

    if retried:
        assert len(exchange.published) == 1
        assert message.acks == 1
    else:
        assert exchange.published == []
        assert message.rejects == [False]


class RecordingLogger:
    """Sustituye al logger de structlog del módulo: guarda (nivel, evento, campos)."""

    def __init__(self) -> None:
        self.events: list[tuple[str, str, dict[str, Any]]] = []

    def _record(self, level: str, event: str, **fields: Any) -> None:
        self.events.append((level, event, fields))

    def info(self, event: str, **fields: Any) -> None:
        self._record("info", event, **fields)

    def warning(self, event: str, **fields: Any) -> None:
        self._record("warning", event, **fields)

    def exception(self, event: str, **fields: Any) -> None:
        self._record("error", event, **fields)


async def test_consumer_ack_failure_is_logged(monkeypatch: pytest.MonkeyPatch) -> None:
    recorder = RecordingLogger()
    monkeypatch.setattr(consumer_module, "logger", recorder)
    message = FakeIncomingMessage(
        VALID_BODY, ack_error=ChannelInvalidStateError("channel closed")
    )

    await _consumer(StubUseCase(Outcome.ACK)).handle(_incoming(message))

    assert (
        "warning",
        "ack_failed",
        {"action": "ack", "error": "ChannelInvalidStateError"},
    ) in recorder.events


async def test_consumer_binds_log_context() -> None:
    message = FakeIncomingMessage(
        VALID_BODY, message_id="m-ctx", correlation_id="req-ctx"
    )
    use_case = StubUseCase()

    await _consumer(use_case).handle(_incoming(message))

    assert use_case.log_context["message_id"] == "m-ctx"
    assert use_case.log_context["request_id"] == "req-ctx"
    assert use_case.log_context["retry_count"] == 0
    # Al terminar, el contexto se limpia.
    assert "message_id" not in structlog.contextvars.get_contextvars()
