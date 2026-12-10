"""Respuestas de los endpoints de salud."""

from typing import Literal

from pydantic import BaseModel

from service_requests.services.readiness import CheckStatus

__all__ = ["CheckStatus", "LivenessResponse", "ReadinessResponse"]


class LivenessResponse(BaseModel):
    status: Literal["ok"] = "ok"


class ReadinessResponse(BaseModel):
    status: Literal["ok", "unavailable"]
    checks: dict[str, CheckStatus]
