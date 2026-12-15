"""Handlers por tipo de solicitud y su registro `type_code → handler`.

Agregar un tipo nuevo = fila en `request_types` (migración de datos) + una clase
handler + una línea en `build_handlers`. El consumidor y el caso de uso no
cambian.
"""

from typing import Any, Protocol

from service_requests.db.models import ServiceRequest
from service_requests.services.processing import IntegrationError, RequestHandler

MAX_SIMULATED_DELAY_SECONDS = 10  # httpbin limita /delay a 10 s


class PostsAndUsersApi(Protocol):
    """JSONPlaceholder."""

    async def get_post(self, post_id: int) -> dict[str, Any]: ...

    async def get_user(self, user_id: int) -> dict[str, Any]: ...


class FaultApi(Protocol):
    """httpbin: errores y latencia a pedido."""

    async def status(self, code: int) -> None: ...

    async def delay(self, seconds: int) -> None: ...


class InternalProcessingApi(Protocol):
    """Microservicio interno (en local, el mock)."""

    async def process(self, service_request: ServiceRequest) -> dict[str, Any]: ...


def _int_field(
    payload: dict[str, Any],
    name: str,
    *,
    default: int | None = None,
    minimum: int,
    maximum: int | None = None,
) -> int | None:
    """Lee un entero del payload; si es inválido, error permanente (no se reintenta)."""
    value = payload.get(name, default)
    if value is None:
        return None
    # bool es subclase de int: true/false no son ids válidos.
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or value < minimum
        or (maximum is not None and value > maximum)
    ):
        limits = f">= {minimum}" if maximum is None else f"{minimum}-{maximum}"
        raise IntegrationError(
            "payload", f"'{name}' must be an integer {limits}", retryable=False
        )
    return value


def _required_int(payload: dict[str, Any], name: str) -> int:
    value = _int_field(payload, name, default=1, minimum=1)
    assert value is not None  # tiene default
    return value


class DocumentProcessingHandler:
    """API interna + JSONPlaceholder `/posts/{reference_id}` (por defecto 1)."""

    def __init__(
        self, internal: InternalProcessingApi, placeholder: PostsAndUsersApi
    ) -> None:
        self._internal = internal
        self._placeholder = placeholder

    async def handle(self, service_request: ServiceRequest) -> dict[str, Any]:
        reference_id = _required_int(service_request.payload, "reference_id")
        internal = await self._internal.process(service_request)
        post = await self._placeholder.get_post(reference_id)
        return {
            "internal": internal,
            "reference": {"id": post.get("id"), "title": post.get("title")},
        }


class OrderProcessingHandler:
    """JSONPlaceholder `/users/{customer_id}` (por defecto 1) + API interna."""

    def __init__(
        self, placeholder: PostsAndUsersApi, internal: InternalProcessingApi
    ) -> None:
        self._placeholder = placeholder
        self._internal = internal

    async def handle(self, service_request: ServiceRequest) -> dict[str, Any]:
        customer_id = _required_int(service_request.payload, "customer_id")
        customer = await self._placeholder.get_user(customer_id)
        internal = await self._internal.process(service_request)
        return {
            "customer": {
                "id": customer.get("id"),
                "name": customer.get("name"),
                "email": customer.get("email"),
            },
            "internal": internal,
        }


class DataEnrichmentHandler:
    """JSONPlaceholder `/users/{user_id}` + httpbin opcional para simular fallas.

    - `simulate_status` (100-599): llama a httpbin `/status/{code}`.
    - `simulate_delay_seconds` (0-10): llama a httpbin `/delay/{n}`.
    """

    def __init__(self, placeholder: PostsAndUsersApi, faults: FaultApi) -> None:
        self._placeholder = placeholder
        self._faults = faults

    async def handle(self, service_request: ServiceRequest) -> dict[str, Any]:
        payload = service_request.payload
        # Primero se valida todo: un payload inválido no gasta llamadas HTTP.
        user_id = _required_int(payload, "user_id")
        status = _int_field(payload, "simulate_status", minimum=100, maximum=599)
        delay = _int_field(
            payload,
            "simulate_delay_seconds",
            minimum=0,
            maximum=MAX_SIMULATED_DELAY_SECONDS,
        )

        user = await self._placeholder.get_user(user_id)
        simulated: dict[str, int] = {}
        if status is not None:
            await self._faults.status(status)
            simulated["status"] = status
        if delay is not None:
            await self._faults.delay(delay)
            simulated["delay_seconds"] = delay
        company = user.get("company")
        return {
            "user": {
                "id": user.get("id"),
                "name": user.get("name"),
                "email": user.get("email"),
                "company": company.get("name") if isinstance(company, dict) else None,
            },
            "simulated": simulated or None,
        }


def build_handlers(
    placeholder: PostsAndUsersApi,
    faults: FaultApi,
    internal: InternalProcessingApi,
) -> dict[str, RequestHandler]:
    """Registro de handlers: un `type_code` activo → su handler."""
    return {
        "DOCUMENT_PROCESSING": DocumentProcessingHandler(internal, placeholder),
        "ORDER_PROCESSING": OrderProcessingHandler(placeholder, internal),
        "DATA_ENRICHMENT": DataEnrichmentHandler(placeholder, faults),
    }
