"""Endpoints de solicitudes de servicio.

El router no conoce SQLAlchemy: recibe `ServiceRequestService` por `Depends`.
"""

from http import HTTPStatus
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query, Response

from service_requests.api.deps import ServiceRequestServiceDep
from service_requests.api.errors import problem_responses
from service_requests.domain.service_request import ServiceRequestStatus
from service_requests.schemas.pagination import Page
from service_requests.schemas.service_requests import (
    ServiceRequestCreate,
    ServiceRequestRead,
)

router = APIRouter(prefix="/service-requests", tags=["service-requests"])


@router.post(
    "",
    status_code=HTTPStatus.CREATED,
    response_model=ServiceRequestRead,
    responses=problem_responses(HTTPStatus.UNPROCESSABLE_CONTENT),
)
async def create_service_request(
    body: ServiceRequestCreate,
    service: ServiceRequestServiceDep,
    response: Response,
) -> ServiceRequestRead:
    """Crea una solicitud en estado `PENDING`.

    Responde 422 si el `type_code` no existe o está inactivo.
    """
    created = await service.create(body.type_code, body.payload)
    response.headers["Location"] = f"/service-requests/{created.id}"
    # Se convierte aquí, antes del commit, sin depender de cargas perezosas.
    return ServiceRequestRead.model_validate(created)


@router.get(
    "/{service_request_id}",
    response_model=ServiceRequestRead,
    responses=problem_responses(HTTPStatus.NOT_FOUND, HTTPStatus.UNPROCESSABLE_CONTENT),
)
async def get_service_request(
    service_request_id: UUID, service: ServiceRequestServiceDep
) -> ServiceRequestRead:
    """Devuelve una solicitud por su id (404 si no existe)."""
    service_request = await service.get(service_request_id)
    return ServiceRequestRead.model_validate(service_request)


@router.get(
    "",
    response_model=Page[ServiceRequestRead],
    responses=problem_responses(HTTPStatus.UNPROCESSABLE_CONTENT),
)
async def list_service_requests(
    service: ServiceRequestServiceDep,
    status: ServiceRequestStatus | None = None,
    page: Annotated[int, Query(ge=1)] = 1,
    size: Annotated[int, Query(ge=1, le=100)] = 20,
) -> Page[ServiceRequestRead]:
    """Lista paginada, de la más reciente a la más antigua; filtra por estado."""
    result = await service.list(status=status, page=page, size=size)
    return Page[ServiceRequestRead](
        items=[ServiceRequestRead.model_validate(item) for item in result.items],
        total=result.total,
        page=result.page,
        size=result.size,
    )
