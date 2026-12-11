"""Respuesta paginada genérica."""

from pydantic import BaseModel


class Page[T](BaseModel):
    """Una página de resultados: `items` más los datos para pedir las demás."""

    items: list[T]
    total: int
    page: int
    size: int
