"""Publicación de eventos del outbox en RabbitMQ con publisher confirms."""

import json
from typing import Final

from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractExchange, HeadersType
from aio_pika.exceptions import AMQPError, ChannelInvalidStateError

from service_requests.db.models import Outbox
from service_requests.services.outbox_relay import PublishFailed

# Errores que significan "el broker no confirmó":
# - AMQPError: incluye DeliveryError (nack), PublishError (no enrutable) y
#   AMQPConnectionError/ConnectionClosed (conexión caída).
# - ChannelInvalidStateError (hereda de RuntimeError): canal cerrado mientras
#   la conexión robusta se recupera.
# - OSError/ConnectionError y TimeoutError: socket caído o sin confirm a tiempo.
PUBLISH_ERRORS: Final = (
    AMQPError,
    ChannelInvalidStateError,
    ConnectionError,
    OSError,
    TimeoutError,
)


def build_message(message: Outbox) -> Message:
    """Convierte un evento del outbox en un mensaje AMQP persistente."""
    headers: HeadersType = {"event_type": message.event_type}
    if message.request_id is not None:
        headers["x-request-id"] = message.request_id
    return Message(
        body=json.dumps(message.payload, separators=(",", ":")).encode(),
        content_type="application/json",
        content_encoding="utf-8",
        delivery_mode=DeliveryMode.PERSISTENT,
        message_id=str(message.id),  # el worker deduplicará por este id (día 4)
        correlation_id=message.request_id,  # None si no hubo X-Request-ID
        type=message.event_type,
        timestamp=message.created_at,
        headers=headers,
    )


class RabbitMQEventPublisher:
    """Cumple `EventPublisher`. Publica en el exchange principal y espera el confirm.

    El canal debe abrirse con `publisher_confirms=True` y `on_return_raises=True`
    (un mensaje sin cola enlazada lanza `PublishError` en vez de perderse).
    """

    def __init__(self, exchange: AbstractExchange, timeout_seconds: float) -> None:
        self._exchange = exchange
        self._timeout_seconds = timeout_seconds

    async def publish(self, message: Outbox) -> None:
        try:
            await self._exchange.publish(
                build_message(message),
                routing_key=message.event_type,
                mandatory=True,
                timeout=self._timeout_seconds,
            )
        except PUBLISH_ERRORS as exc:
            raise PublishFailed(type(exc).__name__) from exc
