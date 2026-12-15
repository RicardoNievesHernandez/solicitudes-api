"""Endpoints de solicitudes de servicio.

El router no conoce SQLAlchemy ni Redis: recibe `ServiceRequestService` por
`Depends`.
"""

from http import HTTPStatus
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Query, Response

from service_requests.api.deps import RequestIdDep, ServiceRequestServiceDep
from service_requests.api.errors import problem_responses
from service_requests.domain.service_request import ServiceRequestStatus
from service_requests.schemas.pagination import Page
from service_requests.schemas.service_requests import (
    ServiceRequestCreate,
    ServiceRequestRead,
)

router = APIRouter(prefix="/service-requests", tags=["service-requests"])

# Documenta en OpenAPI el header X-Cache del 200 de GET /service-requests/{id}.
X_CACHE_RESPONSE: dict[int | str, dict[str, Any]] = {
    HTTPStatus.OK: {
        "headers": {
            "X-Cache": {
                "description": "HIT, MISS o BYPASS (Redis no respondió)",
                "schema": {"type": "string", "enum": ["HIT", "MISS", "BYPASS"]},
            }
        }
    }
}


@router.post(
    "",
    status_code=HTTPStatus.CREATED,
    response_model=ServiceRequestRead,
    responses=problem_responses(HTTPStatus.UNPROCESSABLE_CONTENT),
)
async def create_service_request(
    body: ServiceRequestCreate,
    service: ServiceRequestServiceDep,
    request_id: RequestIdDep,
    response: Response,
) -> ServiceRequestRead:
    """Crea una solicitud en estado `PENDING` y su evento en el outbox.

    Responde 422 si el `type_code` no existe o está inactivo.
    """
    created = await service.create(body.type_code, body.payload, request_id=request_id)
    response.headers["Location"] = f"/service-requests/{created.id}"
    # Se convierte aquí, antes del commit, sin depender de cargas perezosas.
    return ServiceRequestRead.model_validate(created)


@router.get(
    "/{service_request_id}",
    response_model=ServiceRequestRead,
    responses={
        **X_CACHE_RESPONSE,
        **problem_responses(HTTPStatus.NOT_FOUND, HTTPStatus.UNPROCESSABLE_CONTENT),
    },
)
async def get_service_request(
    service_request_id: UUID, service: ServiceRequestServiceDep, response: Response
) -> ServiceRequestRead:
    """Devuelve una solicitud por su id (404 si no existe).

    Usa cache-aside con Redis; el header `X-Cache` dice si vino del cache (`HIT`),
    de Postgres (`MISS`) o de Postgres porque Redis no respondió (`BYPASS`).
    """
    result = await service.get_cached(service_request_id)
    response.headers["X-Cache"] = result.cache_status
    return result.service_request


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
