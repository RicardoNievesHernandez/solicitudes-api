"""Dependencias (`Depends`) compartidas por los routers.

Las pruebas sustituyen estas funciones con `app.dependency_overrides`.
"""

from functools import lru_cache
from typing import Annotated

from fastapi import Depends

from service_requests.config import Settings
from service_requests.services.readiness import ReadinessCheck, TcpCheck


@lru_cache
def get_settings() -> Settings:
    """Único punto de acceso a `Settings` desde la capa HTTP (se lee una sola vez)."""
    return Settings()


SettingsDep = Annotated[Settings, Depends(get_settings)]


def get_readiness_checks(settings: SettingsDep) -> list[ReadinessCheck]:
    """Chequeos que usa `/health/ready`: una conexión TCP a cada servicio."""
    timeout = settings.health_check_timeout_seconds
    return [
        TcpCheck("postgres", settings.postgres_host, settings.postgres_port, timeout),
        TcpCheck("redis", settings.redis_host, settings.redis_port, timeout),
        TcpCheck("rabbitmq", settings.rabbitmq_host, settings.rabbitmq_port, timeout),
    ]


ReadinessChecksDep = Annotated[list[ReadinessCheck], Depends(get_readiness_checks)]
