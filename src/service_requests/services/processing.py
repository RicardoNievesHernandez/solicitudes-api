"""Caso de uso del worker: procesar una solicitud de servicio.

No conoce aio-pika, httpx, Redis ni SQLAlchemy: depende de Protocols. El
proceso que lo arma con las implementaciones reales está en `worker/__main__.py`.

Flujo en tres pasos, con transacciones cortas (ninguna llamada HTTP dentro de
una transacción):

1. tx1: ¿el mensaje ya está en el inbox? → bloquea la solicitud y la pasa de
   `PENDING` a `PROCESSING`.
2. Handler del tipo de solicitud (APIs externas e interna), fuera de transacción.
3. tx2: registra el mensaje en el inbox y guarda el estado final
   (`COMPLETED` o `FAILED`) con su `result`.
"""

import logging
from collections.abc import Callable, Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Protocol
from uuid import UUID

from service_requests.db.models import ServiceRequest
from service_requests.domain.errors import InvalidStatusTransition
from service_requests.domain.service_request import (
    ServiceRequestStatus,
    ensure_transition,
)
from service_requests.services.service_requests import (
    CacheUnavailable,
    ServiceRequestCache,
)

logger = logging.getLogger(__name__)

FINISHED_STATUSES = frozenset(
    {ServiceRequestStatus.COMPLETED, ServiceRequestStatus.FAILED}
)


class Outcome(StrEnum):
    """Qué debe hacer el consumidor con el mensaje."""

    ACK = "ACK"  # terminado, duplicado o ya finalizado
    RETRY = "RETRY"  # error transitorio con reintentos disponibles
    DEAD_LETTER = "DEAD_LETTER"  # agotó reintentos, error permanente o inválido


@dataclass(frozen=True, slots=True)
class ProcessingMessage:
    """Lo que el caso de uso necesita del mensaje AMQP."""

    message_id: str
    service_request_id: UUID
    retry_count: int
    correlation_id: str | None


class IntegrationError(Exception):
    """Falla de una API externa o interna. La lanzan los adaptadores de integrations/.

    `retryable=True`: error transitorio (5xx, 429, red, timeout, circuito
    abierto); vale la pena reintentar. `retryable=False`: error permanente
    (otro 4xx, JSON inválido, payload inválido); reintentar no cambia nada.
    """

    def __init__(self, api: str, message: str, *, retryable: bool) -> None:
        self.api = api
        self.message = message
        self.retryable = retryable
        super().__init__(f"{api}: {message}")


class CircuitOpenError(IntegrationError):
    """El circuito de esa API está abierto: se falla rápido sin llamarla."""

    def __init__(self, api: str) -> None:
        super().__init__(api, "circuit open", retryable=True)


class RequestHandler(Protocol):
    """Procesa un tipo de solicitud (uno por `type_code`)."""

    async def handle(self, service_request: ServiceRequest) -> dict[str, Any]:
        """Procesa la solicitud y devuelve su `result`. Lanza `IntegrationError`."""
        ...


class ProcessingRepository(Protocol):
    """Acceso a datos del worker, dentro de una transacción."""

    async def is_processed(self, message_id: str) -> bool: ...

    async def get_for_update(
        self, service_request_id: UUID
    ) -> ServiceRequest | None: ...

    async def mark_processed(self, message_id: str) -> bool:
        """Inserta en el inbox; False si ya existía (otro proceso ganó)."""
        ...


# Abre una transacción y entrega el repositorio; commit al salir bien,
# rollback si sale con una excepción.
ProcessingScope = Callable[[], AbstractAsyncContextManager[ProcessingRepository]]


@dataclass(frozen=True, slots=True)
class _Failure:
    """Por qué falló el handler; se guarda en `result.error` si es definitivo."""

    type: str
    api: str | None
    message: str
    retryable: bool


class _AlreadyProcessed(Exception):
    """Otro worker registró el mensaje primero: se aborta tx2 (rollback)."""


class ProcessServiceRequest:
    """Procesa un mensaje `service_request.created` de forma idempotente."""

    def __init__(
        self,
        scope: ProcessingScope,
        handlers: Mapping[str, RequestHandler],
        cache: ServiceRequestCache,
        *,
        max_retries: int,
    ) -> None:
        self._scope = scope
        self._handlers = handlers
        self._cache = cache
        self._max_retries = max_retries

    async def execute(self, message: ProcessingMessage) -> Outcome:
        """Procesa el mensaje y dice qué hacer con él (ack, reintento o DLQ).

        Los errores de infraestructura (p. ej. Postgres caído) no se capturan:
        salen de aquí y los maneja el consumidor.
        """
        extra = {
            "message_id": message.message_id,
            "service_request_id": str(message.service_request_id),
        }

        # --- Paso 1 (tx1): inbox, bloqueo y PENDING → PROCESSING ---
        changed = False
        async with self._scope() as repository:
            if await repository.is_processed(message.message_id):
                logger.info("duplicate_message_skipped", extra=extra)
                return Outcome.ACK
            service_request = await repository.get_for_update(
                message.service_request_id
            )
            if service_request is None:
                # Con el outbox la solicitud siempre existe: error permanente.
                logger.warning("service_request_not_found", extra=extra)
                return Outcome.DEAD_LETTER
            if service_request.status in FINISHED_STATUSES:
                logger.info(
                    "service_request_already_finished",
                    extra={**extra, "status": str(service_request.status)},
                )
                return Outcome.ACK
            if service_request.status == ServiceRequestStatus.PENDING:
                ensure_transition(
                    service_request.status, ServiceRequestStatus.PROCESSING
                )
                service_request.status = ServiceRequestStatus.PROCESSING
                changed = True
            # PROCESSING: es un reintento o una reentrega; sigue sin cambios.
        if changed:
            await self._invalidate(message.service_request_id)

        # --- Paso 2: handler del tipo, fuera de transacción ---
        result, failure = await self._run_handler(service_request, extra)
        if (
            failure is not None
            and failure.retryable
            and message.retry_count < self._max_retries
        ):
            logger.warning(
                "processing_retry_scheduled",
                extra={
                    **extra,
                    "retry_count": message.retry_count,
                    "api": failure.api,
                    "error": failure.message,
                },
            )
            return Outcome.RETRY

        # --- Paso 3 (tx2): inbox + estado final ---
        new_status = (
            ServiceRequestStatus.COMPLETED
            if failure is None
            else ServiceRequestStatus.FAILED
        )
        if failure is not None:
            result = {
                "error": {
                    "type": failure.type,
                    "api": failure.api,
                    "message": failure.message,
                    "retry_count": message.retry_count,
                }
            }
        try:
            async with self._scope() as repository:
                if not await repository.mark_processed(message.message_id):
                    raise _AlreadyProcessed
                current = await repository.get_for_update(message.service_request_id)
                if current is None:
                    raise _AlreadyProcessed
                ensure_transition(current.status, new_status)
                current.status = new_status
                current.result = result
        except _AlreadyProcessed:
            logger.info("duplicate_message_skipped", extra=extra)
            return Outcome.ACK
        except InvalidStatusTransition as exc:
            # Otro proceso ya la terminó: no se pisa su resultado.
            logger.warning(
                "service_request_status_changed",
                extra={**extra, "error": str(exc)},
            )
            return Outcome.ACK
        await self._invalidate(message.service_request_id)

        if failure is None:
            logger.info("service_request_completed", extra=extra)
            return Outcome.ACK
        logger.warning(
            "service_request_failed",
            extra={
                **extra,
                "error_type": failure.type,
                "api": failure.api,
                "error": failure.message,
                "retry_count": message.retry_count,
            },
        )
        return Outcome.DEAD_LETTER

    async def _run_handler(
        self, service_request: ServiceRequest, extra: dict[str, str]
    ) -> tuple[dict[str, Any], _Failure | None]:
        """Corre el handler: devuelve `(result, None)` o `({}, fallo)`."""
        handler = self._handlers.get(service_request.type_code)
        if handler is None:
            return {}, _Failure(
                type="no_handler",
                api=None,
                message=f"No handler for type '{service_request.type_code}'",
                retryable=False,
            )
        try:
            return await handler.handle(service_request), None
        except IntegrationError as exc:
            return {}, _Failure(
                type="circuit_open"
                if isinstance(exc, CircuitOpenError)
                else "integration_error",
                api=exc.api,
                message=exc.message,
                retryable=exc.retryable,
            )
        except Exception as exc:
            # Bug o dato inesperado: se trata como transitorio (se reintenta).
            logger.exception("handler_unexpected_error", extra=extra)
            return {}, _Failure(
                type="unexpected_error",
                api=None,
                message=f"{type(exc).__name__}: {exc}",
                retryable=True,
            )

    async def _invalidate(self, service_request_id: UUID) -> None:
        """Borra la solicitud del cache; si Redis falla, el TTL lo corrige."""
        try:
            await self._cache.invalidate(service_request_id)
        except CacheUnavailable as exc:
            cause = exc.__cause__ if exc.__cause__ is not None else exc
            logger.warning(
                "cache_invalidation_failed",
                extra={
                    "service_request_id": str(service_request_id),
                    "error": type(cause).__name__,
                },
            )
