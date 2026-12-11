"""Errores de negocio. La capa HTTP los traduce a Problem Details (RFC 9457)."""

from typing import TYPE_CHECKING, Literal
from uuid import UUID

if TYPE_CHECKING:
    from service_requests.domain.service_request import ServiceRequestStatus


class DomainError(Exception):
    """Base de errores de negocio."""


class RequestTypeNotAvailable(DomainError):
    """El tipo de solicitud no existe o está inactivo."""

    def __init__(self, code: str, *, reason: Literal["not_found", "inactive"]) -> None:
        self.code = code
        self.reason = reason
        if reason == "not_found":
            message = f"Request type '{code}' does not exist"
        else:
            message = f"Request type '{code}' is not active"
        super().__init__(message)


class ServiceRequestNotFound(DomainError):
    """No existe una solicitud con ese id."""

    def __init__(self, service_request_id: UUID) -> None:
        self.service_request_id = service_request_id
        super().__init__(f"Service request '{service_request_id}' was not found")


class InvalidStatusTransition(DomainError):
    """El cambio de estado no está permitido por las reglas de negocio."""

    def __init__(
        self, current: ServiceRequestStatus, new: ServiceRequestStatus
    ) -> None:
        self.current = current
        self.new = new
        super().__init__(f"Cannot change status from {current} to {new}")
