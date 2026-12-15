"""Consumidor AMQP de `service_requests.process`: decide ack, reintento o DLQ.

No usa `message.process()`: con `requeue=False` mandaría cualquier excepción
directo a la DLQ, sin reintento. Aquí el enrutamiento es explícito.
"""

import json
from collections.abc import Awaitable, Callable
from typing import Any, Final, Protocol
from uuid import UUID

import structlog
from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractExchange, AbstractIncomingMessage, HeadersType
from aio_pika.exceptions import AMQPError, ChannelInvalidStateError

from service_requests.messaging.publisher import PUBLISH_ERRORS
from service_requests.messaging.topology import RETRY_QUEUE
from service_requests.services.processing import Outcome, ProcessingMessage

RETRY_COUNT_HEADER: Final = "x-retry-count"
# Headers que pone el broker al hacer dead-lettering; no se copian al
# republicar: describen el viaje anterior y RabbitMQ los usa para detectar ciclos.
BROKER_HEADER_PREFIXES: Final = ("x-death", "x-first-death", "x-last-death")
# ack/nack/reject sobre un canal que se cayó (o se recuperó tras reconexión).
SETTLE_ERRORS: Final = (ChannelInvalidStateError, AMQPError)

logger = structlog.stdlib.get_logger(__name__)


class InvalidMessage(Exception):
    """El mensaje no tiene la forma esperada: va directo a la DLQ."""


class MessageProcessor(Protocol):
    """Lo que el consumidor necesita del caso de uso (`ProcessServiceRequest`)."""

    async def execute(self, message: ProcessingMessage) -> Outcome: ...


def retry_count(message: AbstractIncomingMessage) -> int:
    """Lee `x-retry-count` (0 si falta o no es un entero >= 0)."""
    value = (message.headers or {}).get(RETRY_COUNT_HEADER)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return 0
    return value


def parse_message(message: AbstractIncomingMessage) -> ProcessingMessage:
    """`message_id` obligatorio; body JSON con `service_request_id` (UUID)."""
    if not message.message_id:
        raise InvalidMessage("missing message_id")
    try:
        body: Any = json.loads(message.body)
    except ValueError as exc:
        raise InvalidMessage("body is not valid JSON") from exc
    raw_id = body.get("service_request_id") if isinstance(body, dict) else None
    if not isinstance(raw_id, str):
        raise InvalidMessage("missing service_request_id")
    try:
        service_request_id = UUID(raw_id)
    except ValueError as exc:
        raise InvalidMessage("service_request_id is not a UUID") from exc
    return ProcessingMessage(
        message_id=message.message_id,
        service_request_id=service_request_id,
        retry_count=retry_count(message),
        correlation_id=message.correlation_id,
    )


def build_retry_message(message: AbstractIncomingMessage, next_count: int) -> Message:
    """Copia el mensaje con `x-retry-count = next_count`, persistente.

    Conserva el `message_id`: el inbox solo se escribe con el resultado final,
    así que el reintento se vuelve a procesar (no es un duplicado).
    """
    headers: HeadersType = {
        key: value
        for key, value in (message.headers or {}).items()
        if not key.startswith(BROKER_HEADER_PREFIXES)
    }
    headers[RETRY_COUNT_HEADER] = next_count
    return Message(
        body=message.body,
        content_type=message.content_type,
        content_encoding=message.content_encoding,
        delivery_mode=DeliveryMode.PERSISTENT,
        message_id=message.message_id,
        correlation_id=message.correlation_id,
        type=message.type,
        timestamp=message.timestamp,
        headers=headers,
    )


class ServiceRequestConsumer:
    """Recibe cada mensaje, llama al caso de uso y lo confirma según el resultado."""

    def __init__(
        self,
        use_case: MessageProcessor,
        retry_exchange: AbstractExchange,
        *,
        max_retries: int,
        publish_timeout_seconds: float,
    ) -> None:
        self._use_case = use_case
        self._retry_exchange = retry_exchange
        self._max_retries = max_retries
        self._publish_timeout_seconds = publish_timeout_seconds

    async def handle(self, message: AbstractIncomingMessage) -> None:
        """Nunca lanza. Decide ack / reintento / DLQ."""
        count = retry_count(message)
        # Cada mensaje corre en su propia tarea (contextvars aislados); el
        # context manager además los limpia al terminar.
        with structlog.contextvars.bound_contextvars(
            message_id=message.message_id,
            request_id=message.correlation_id,
            retry_count=count,
        ):
            await self._handle(message, count)

    async def _handle(self, message: AbstractIncomingMessage, count: int) -> None:
        try:
            parsed = parse_message(message)
        except InvalidMessage as exc:
            logger.warning("invalid_message", error=str(exc))
            await self._settle("reject", lambda: message.reject(requeue=False))
            return

        try:
            outcome = await self._use_case.execute(parsed)
        except Exception:
            # P. ej. Postgres caído. Si se agotan los reintentos, la solicitud
            # puede quedar en PROCESSING (no se pudo escribir FAILED).
            logger.exception("message_handling_failed")
            outcome = (
                Outcome.RETRY if count < self._max_retries else Outcome.DEAD_LETTER
            )

        if outcome == Outcome.ACK:
            await self._settle("ack", message.ack)
        elif outcome == Outcome.RETRY:
            await self._retry(message, count + 1)
        else:
            logger.warning("message_dead_lettered")
            await self._settle("reject", lambda: message.reject(requeue=False))

    async def _retry(self, message: AbstractIncomingMessage, next_count: int) -> None:
        """Publica la copia en la cola de reintento y, ya confirmada, hace ack."""
        try:
            await self._retry_exchange.publish(
                build_retry_message(message, next_count),
                routing_key=RETRY_QUEUE,
                mandatory=True,
                timeout=self._publish_timeout_seconds,
            )
        except PUBLISH_ERRORS as exc:
            # Vuelve a la cola principal; el inbox protege de duplicados.
            logger.warning("retry_publish_failed", error=type(exc).__name__)
            await self._settle("nack", lambda: message.nack(requeue=True))
            return
        logger.info("message_retry_published", next_retry_count=next_count)
        await self._settle("ack", message.ack)

    @staticmethod
    async def _settle(action: str, operation: Callable[[], Awaitable[None]]) -> None:
        """ack/nack/reject sin lanzar: si el canal cayó, RabbitMQ lo reentrega."""
        try:
            await operation()
        except SETTLE_ERRORS as exc:
            logger.warning("ack_failed", action=action, error=type(exc).__name__)
