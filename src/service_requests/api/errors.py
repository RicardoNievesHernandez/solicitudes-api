"""Errores HTTP en formato Problem Details (RFC 9457).

Todas las respuestas de error usan `Content-Type: application/problem+json`,
con `type="about:blank"` y `title` igual a la frase HTTP estándar; el detalle
específico va en `detail`.
"""

import logging
from collections.abc import Mapping
from http import HTTPStatus
from typing import Any

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from service_requests.domain.errors import (
    DomainError,
    InvalidStatusTransition,
    RequestTypeNotAvailable,
    ServiceRequestNotFound,
)
from service_requests.schemas.problem import ProblemDetails

PROBLEM_JSON = "application/problem+json"

logger = logging.getLogger(__name__)

# Código HTTP de cada error de dominio. Se busca recorriendo el MRO, así una
# subclase nueva hereda el código de su padre si no tiene uno propio.
DOMAIN_ERROR_STATUS: Mapping[type[DomainError], int] = {
    RequestTypeNotAvailable: HTTPStatus.UNPROCESSABLE_CONTENT,
    ServiceRequestNotFound: HTTPStatus.NOT_FOUND,
    InvalidStatusTransition: HTTPStatus.CONFLICT,
    DomainError: HTTPStatus.BAD_REQUEST,
}


def problem_response(
    request: Request,
    status: int,
    detail: str | None,
    headers: Mapping[str, str] | None = None,
    **extensions: Any,
) -> JSONResponse:
    """Construye una respuesta Problem Details."""
    problem = ProblemDetails(
        title=HTTPStatus(status).phrase,
        status=status,
        detail=detail,
        instance=request.url.path,
        **extensions,
    )
    return JSONResponse(
        content=problem.model_dump(mode="json", exclude_none=True),
        status_code=status,
        headers=headers,
        media_type=PROBLEM_JSON,
    )


def problem_responses(*codes: int) -> dict[int | str, dict[str, Any]]:
    """Documenta en OpenAPI las respuestas de error de un endpoint."""
    return {
        code: {"model": ProblemDetails, "description": HTTPStatus(code).phrase}
        for code in codes
    }


async def http_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    """404 de ruta, 405, etc.; conserva los headers (p. ej. `Allow` en el 405)."""
    assert isinstance(exc, StarletteHTTPException)
    detail = exc.detail if isinstance(exc.detail, str) else None
    return problem_response(request, exc.status_code, detail, headers=exc.headers)


async def validation_exception_handler(
    request: Request, exc: Exception
) -> JSONResponse:
    """422 de validación de Pydantic, con la lista de errores en `errors`."""
    assert isinstance(exc, RequestValidationError)
    return problem_response(
        request,
        HTTPStatus.UNPROCESSABLE_CONTENT,
        "Request validation failed",
        errors=jsonable_encoder(exc.errors()),
    )


async def domain_error_handler(request: Request, exc: Exception) -> JSONResponse:
    """Errores de negocio → 422, 404, 409 (o 400 si no tienen código propio)."""
    status = next(
        (
            DOMAIN_ERROR_STATUS[cls]
            for cls in type(exc).__mro__
            if cls in DOMAIN_ERROR_STATUS
        ),
        HTTPStatus.BAD_REQUEST,
    )
    return problem_response(request, status, str(exc))


async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    """500 genérico: registra la excepción pero nunca expone su mensaje.

    Starlette lo ejecuta en `ServerErrorMiddleware`, por fuera de
    `RequestIdMiddleware`: por eso el `X-Request-ID` se agrega aquí.
    """
    logger.exception("unhandled_error", exc_info=exc)
    request_id: str | None = getattr(request.state, "request_id", None)
    headers = {"X-Request-ID": request_id} if request_id is not None else None
    return problem_response(
        request,
        HTTPStatus.INTERNAL_SERVER_ERROR,
        "Internal server error",
        headers=headers,
    )


def register_exception_handlers(app: FastAPI) -> None:
    """Registra los manejadores de errores en la app."""
    app.add_exception_handler(StarletteHTTPException, http_exception_handler)
    app.add_exception_handler(RequestValidationError, validation_exception_handler)
    app.add_exception_handler(DomainError, domain_error_handler)
    app.add_exception_handler(Exception, unhandled_exception_handler)
