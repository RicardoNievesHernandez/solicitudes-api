"""Proceso API: app factory y lifespan.

Arranque local: `uv run uvicorn service_requests.main:app --reload`.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from service_requests.api import health, service_requests
from service_requests.api.deps import get_settings
from service_requests.api.errors import register_exception_handlers
from service_requests.api.middleware import RequestIdMiddleware
from service_requests.cache.redis_cache import create_redis_client
from service_requests.db.session import create_engine, create_sessionmaker
from service_requests.observability import configure_logging


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Crea el engine de SQLAlchemy y el cliente de Redis; los cierra al apagar.

    Ninguno abre conexiones al crearse: la API arranca aunque Postgres o Redis
    estén abajo (`/health/ready` lo reporta).
    """
    settings = get_settings()
    engine = create_engine(settings)
    app.state.engine = engine
    app.state.sessionmaker = create_sessionmaker(engine)
    app.state.redis = create_redis_client(settings)
    try:
        yield
    finally:
        await app.state.redis.aclose()
        await engine.dispose()


def create_app() -> FastAPI:
    """Construye la aplicación FastAPI con logs, middleware, routers y errores."""
    configure_logging(get_settings().log_level)
    app = FastAPI(title="solicitudes-api", version="0.4.0", lifespan=lifespan)
    app.add_middleware(RequestIdMiddleware)
    register_exception_handlers(app)
    app.include_router(health.router)
    app.include_router(service_requests.router)
    return app


app = create_app()
