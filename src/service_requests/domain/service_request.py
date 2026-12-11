"""Estados de una solicitud de servicio y sus transiciones válidas."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Final

from service_requests.domain.errors import InvalidStatusTransition


class ServiceRequestStatus(StrEnum):
    """Estados posibles.

    Nombre == valor en cada miembro: SQLAlchemy `Enum` guarda el nombre del
    miembro, así lo que se ve en la base de datos coincide con lo que ve la API.
    """

    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


# Transiciones válidas: PENDING → PROCESSING → COMPLETED | FAILED.
ALLOWED_TRANSITIONS: Final[
    Mapping[ServiceRequestStatus, frozenset[ServiceRequestStatus]]
] = {
    ServiceRequestStatus.PENDING: frozenset({ServiceRequestStatus.PROCESSING}),
    ServiceRequestStatus.PROCESSING: frozenset(
        {ServiceRequestStatus.COMPLETED, ServiceRequestStatus.FAILED}
    ),
    ServiceRequestStatus.COMPLETED: frozenset(),
    ServiceRequestStatus.FAILED: frozenset(),
}


def ensure_transition(current: ServiceRequestStatus, new: ServiceRequestStatus) -> None:
    """Lanza `InvalidStatusTransition` si `current → new` no está permitido."""
    if new not in ALLOWED_TRANSITIONS[current]:
        raise InvalidStatusTransition(current, new)
