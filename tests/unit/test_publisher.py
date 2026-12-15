"""Pruebas de `build_message` y `RabbitMQEventPublisher` con un exchange falso."""

import json
from typing import Any, cast

import pytest
from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractExchange
from aio_pika.exceptions import (
    AMQPConnectionError,
    ChannelInvalidStateError,
    DeliveryError,
)
from fakes import make_outbox

from service_requests.messaging.publisher import RabbitMQEventPublisher, build_message
from service_requests.services.outbox_relay import PublishFailed


def test_build_message_properties() -> None:
    outbox = make_outbox("demo-123")

    message = build_message(outbox)

    assert message.message_id == str(outbox.id)
    assert message.correlation_id == "demo-123"
    assert message.type == "service_request.created"
    assert message.content_type == "application/json"
    assert message.content_encoding == "utf-8"
    assert message.delivery_mode == DeliveryMode.PERSISTENT
    # AMQP guarda segundos enteros; el objeto Message aún conserva el datetime.
    assert message.timestamp == outbox.created_at
    assert message.headers == {
        "event_type": "service_request.created",
        "x-request-id": "demo-123",
    }
    assert json.loads(message.body) == outbox.payload


def test_build_message_without_request_id() -> None:
    message = build_message(make_outbox(None))

    assert "x-request-id" not in message.headers
    assert message.correlation_id is None


class FakeExchange:
    """Registra las publicaciones; lanza `error` si se le pasa uno."""

    def __init__(self, error: BaseException | None = None) -> None:
        self.error = error
        self.calls: list[dict[str, Any]] = []

    async def publish(self, message: Message, routing_key: str, **kwargs: Any) -> None:
        self.calls.append({"message": message, "routing_key": routing_key, **kwargs})
        if self.error is not None:
            raise self.error


async def test_publisher_uses_routing_key_and_timeout() -> None:
    exchange = FakeExchange()
    publisher = RabbitMQEventPublisher(cast(AbstractExchange, exchange), 3.5)
    outbox = make_outbox()

    await publisher.publish(outbox)

    [call] = exchange.calls
    assert call["routing_key"] == "service_request.created"
    assert call["mandatory"] is True
    assert call["timeout"] == 3.5
    assert call["message"].message_id == str(outbox.id)


@pytest.mark.parametrize(
    "error",
    [
        ConnectionError("down"),
        TimeoutError(),
        AMQPConnectionError("closed"),
        ChannelInvalidStateError("channel closed"),
        DeliveryError(None, None),
    ],
    ids=["connection", "timeout", "amqp", "channel", "nack"],
)
async def test_publisher_translates_errors(error: BaseException) -> None:
    # PublishError (no enrutable) necesita un Basic.Return real: se prueba en
    # integración (test_unroutable_publish_fails).
    publisher = RabbitMQEventPublisher(cast(AbstractExchange, FakeExchange(error)), 1)

    with pytest.raises(PublishFailed) as exc_info:
        await publisher.publish(make_outbox())

    assert exc_info.value.__cause__ is error
