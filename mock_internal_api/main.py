"""API interna simulada: un "microservicio" con latencia y errores configurables.

Herramienta de desarrollo: vive fuera de `src/` y no entra en el paquete.
Arranque desde la raíz del repo:

    uv run uvicorn mock_internal_api.main:app --port 8081

En Docker Compose corre como el servicio `mock-internal-api`.
"""

import asyncio
import random
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class MockSettings(BaseSettings):
    """Comportamiento del mock. Solo variables de entorno `MOCK_*` (sin `.env`)."""

    model_config = SettingsConfigDict(env_prefix="MOCK_")

    # Latencia de cada respuesta, en milisegundos.
    latency_ms: int = Field(default=100, ge=0, le=60_000)
    # Proporción de respuestas con error (0 = nunca, 1 = siempre).
    error_rate: float = Field(default=0.0, ge=0, le=1)
    # Código HTTP de los errores simulados.
    error_status: int = Field(default=503, ge=400, le=599)
    # Las primeras N peticiones fallan (para ver los reintentos del worker).
    fail_first_n: int = Field(default=0, ge=0)


class ProcessRequest(BaseModel):
    service_request_id: UUID
    type_code: str
    payload: dict[str, Any]


class ProcessResponse(BaseModel):
    service_request_id: UUID
    type_code: str
    accepted: bool
    processed_at: datetime


def create_app(settings: MockSettings | None = None) -> FastAPI:
    """Construye el mock. El contador de peticiones es por proceso."""
    mock_settings = settings if settings is not None else MockSettings()
    app = FastAPI(title="mock-internal-api", version="0.4.0")
    app.state.requests = 0

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/internal/process", response_model=None)
    async def process(
        body: ProcessRequest, request: Request
    ) -> ProcessResponse | JSONResponse:
        request.app.state.requests += 1
        count: int = request.app.state.requests
        await asyncio.sleep(mock_settings.latency_ms / 1000)
        if (
            count <= mock_settings.fail_first_n
            or random.random() < mock_settings.error_rate
        ):
            return JSONResponse(
                status_code=mock_settings.error_status,
                media_type="application/problem+json",
                content={
                    "type": "about:blank",
                    "title": "Simulated error",
                    "status": mock_settings.error_status,
                    "detail": f"Simulated failure on request #{count}",
                },
            )
        return ProcessResponse(
            service_request_id=body.service_request_id,
            type_code=body.type_code,
            accepted=True,
            processed_at=datetime.now(UTC),
        )

    return app


app = create_app()
