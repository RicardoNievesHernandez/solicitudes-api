"""Proceso API: app factory y lifespan.

Arranque local: `uv run uvicorn service_requests.main:app --reload`.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from service_requests.api import health


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Abre y cierra recursos compartidos de la app.

    Hoy no abre nada. Día 2: engine de SQLAlchemy; día 3: cliente de Redis.
    """
    yield


def create_app() -> FastAPI:
    """Construye la aplicación FastAPI con sus routers."""
    app = FastAPI(title="solicitudes-api", version="0.1.0", lifespan=lifespan)
    app.include_router(health.router)
    return app


app = create_app()
