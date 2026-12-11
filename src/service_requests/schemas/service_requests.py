"""Entrada y salida HTTP de las solicitudes de servicio."""

from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from service_requests.domain.service_request import ServiceRequestStatus


class ServiceRequestCreate(BaseModel):
    """Cuerpo de `POST /service-requests`. Rechaza campos desconocidos."""

    model_config = ConfigDict(extra="forbid")

    type_code: str = Field(
        min_length=1, max_length=50, examples=["DOCUMENT_PROCESSING"]
    )
    payload: dict[str, Any] = Field(
        examples=[{"document_url": "https://example.com/doc.pdf"}]
    )


class ServiceRequestRead(BaseModel):
    """Una solicitud tal como la devuelve la API."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    type_code: str
    payload: dict[str, Any]
    status: ServiceRequestStatus
    result: dict[str, Any] | None
    created_at: datetime
    updated_at: datetime
