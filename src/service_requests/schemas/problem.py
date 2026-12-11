"""Cuerpo de error en formato Problem Details (RFC 9457)."""

from pydantic import BaseModel, ConfigDict


class ProblemDetails(BaseModel):
    """RFC 9457. Admite miembros de extensión (p. ej. `errors`)."""

    model_config = ConfigDict(extra="allow")

    type: str = "about:blank"
    title: str
    status: int
    detail: str | None = None
    instance: str | None = None
