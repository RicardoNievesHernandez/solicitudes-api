"""Dependencias (`Depends`) compartidas por los routers.

Es el punto de composición de la capa HTTP: el único módulo de `api/` que conoce
el engine, la sesión de SQLAlchemy y las clases concretas de repositorio.
Las pruebas sustituyen estas funciones con `app.dependency_overrides`.
"""

from collections.abc import AsyncIterator
from functools import lru_cache
from typing import Annotated

from fastapi import Depends, Request
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from service_requests.config import Settings
from service_requests.db.readiness import PostgresCheck
from service_requests.repositories.request_types import (
    SqlAlchemyRequestTypeRepository,
)
from service_requests.repositories.service_requests import (
    SqlAlchemyServiceRequestRepository,
)
from service_requests.services.readiness import ReadinessCheck, TcpCheck
from service_requests.services.service_requests import ServiceRequestService


@lru_cache
def get_settings() -> Settings:
    """Único punto de acceso a `Settings` desde la capa HTTP (se lee una sola vez)."""
    return Settings()


SettingsDep = Annotated[Settings, Depends(get_settings)]


def get_engine(request: Request) -> AsyncEngine:
    """Engine creado en el `lifespan` de la app."""
    # app.state es Any: anotar la variable evita warn_return_any de mypy.
    engine: AsyncEngine = request.app.state.engine
    return engine


def get_sessionmaker(request: Request) -> async_sessionmaker[AsyncSession]:
    """Fábrica de sesiones creada en el `lifespan` de la app."""
    sessionmaker: async_sessionmaker[AsyncSession] = request.app.state.sessionmaker
    return sessionmaker


EngineDep = Annotated[AsyncEngine, Depends(get_engine)]
SessionmakerDep = Annotated[async_sessionmaker[AsyncSession], Depends(get_sessionmaker)]


async def get_session(sessionmaker: SessionmakerDep) -> AsyncIterator[AsyncSession]:
    """Una sesión (y una transacción) por request.

    Commit si el endpoint termina bien; rollback y se re-lanza la excepción si
    falla, para que los manejadores de errores la conviertan en Problem Details.
    """
    async with sessionmaker() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise
        else:
            await session.commit()


# scope="function": el commit ocurre ANTES de enviar la respuesta; si el commit
# falla, el cliente recibe un error en lugar de un 201 de algo que no se guardó.
SessionDep = Annotated[AsyncSession, Depends(get_session, scope="function")]


def get_service_request_service(session: SessionDep) -> ServiceRequestService:
    """Arma el caso de uso con los repositorios de SQLAlchemy de la sesión actual."""
    return ServiceRequestService(
        requests=SqlAlchemyServiceRequestRepository(session),
        request_types=SqlAlchemyRequestTypeRepository(session),
    )


ServiceRequestServiceDep = Annotated[
    ServiceRequestService, Depends(get_service_request_service)
]


def get_readiness_checks(
    settings: SettingsDep, engine: EngineDep
) -> list[ReadinessCheck]:
    """Chequeos de `/health/ready`: `SELECT 1` a Postgres y TCP a Redis y RabbitMQ."""
    timeout = settings.health_check_timeout_seconds
    return [
        PostgresCheck(engine, timeout),
        TcpCheck("redis", settings.redis_host, settings.redis_port, timeout),
        TcpCheck("rabbitmq", settings.rabbitmq_host, settings.rabbitmq_port, timeout),
    ]


ReadinessChecksDep = Annotated[list[ReadinessCheck], Depends(get_readiness_checks)]
