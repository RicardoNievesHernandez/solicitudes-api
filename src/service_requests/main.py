"""Proceso API: app factory y lifespan.

Arranque local: `uv run uvicorn service_requests.main:app --reload`.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from service_requests.api import health, service_requests
from service_requests.api.deps import get_settings
from service_requests.api.errors import register_exception_handlers
from service_requests.db.session import create_engine, create_sessionmaker


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Crea el engine de SQLAlchemy al arrancar y lo cierra al apagar.

    Crear el engine no abre conexiones: la API arranca aunque Postgres esté
    abajo (`/health/ready` lo reporta). Día 3: cliente de Redis.
    """
    engine = create_engine(get_settings())
    app.state.engine = engine
    app.state.sessionmaker = create_sessionmaker(engine)
    try:
        yield
    finally:
        await engine.dispose()


def create_app() -> FastAPI:
    """Construye la aplicación FastAPI con sus routers y manejadores de errores."""
    app = FastAPI(title="solicitudes-api", version="0.2.0", lifespan=lifespan)
    register_exception_handlers(app)
    app.include_router(health.router)
    app.include_router(service_requests.router)
    return app


app = create_app()
