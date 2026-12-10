"""Endpoints de salud: liveness (`/health`) y readiness (`/health/ready`)."""

from fastapi import APIRouter, Response, status

from service_requests.api.deps import ReadinessChecksDep
from service_requests.schemas.health import LivenessResponse, ReadinessResponse
from service_requests.services.readiness import run_readiness_checks

router = APIRouter(prefix="/health", tags=["health"])


@router.get("", response_model=LivenessResponse)
async def liveness() -> LivenessResponse:
    """Responde 200 mientras el proceso esté vivo; no revisa dependencias."""
    return LivenessResponse()


@router.get(
    "/ready",
    response_model=ReadinessResponse,
    responses={
        status.HTTP_503_SERVICE_UNAVAILABLE: {
            "model": ReadinessResponse,
            "description": "Alguna dependencia no responde",
        }
    },
)
async def readiness(
    checks: ReadinessChecksDep, response: Response
) -> ReadinessResponse:
    """Verifica Postgres, Redis y RabbitMQ en paralelo.

    Responde 200 si todos responden y 503 con el detalle si alguno falla.
    """
    report = await run_readiness_checks(checks)
    if not report.is_ready:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return ReadinessResponse(status="unavailable", checks=report.checks)
    return ReadinessResponse(status="ok", checks=report.checks)
