"""Configuración de la aplicación, leída solo de variables de entorno (o de `.env`)."""

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Variables de entorno que usa la aplicación.

    `extra="ignore"`: `.env` también trae variables que solo usa Docker Compose
    (usuarios y contraseñas) y no deben romper la carga de `Settings`.
    """

    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    postgres_host: str = "localhost"
    postgres_port: int = Field(default=5432, ge=1, le=65535)
    redis_host: str = "localhost"
    redis_port: int = Field(default=6379, ge=1, le=65535)
    rabbitmq_host: str = "localhost"
    rabbitmq_port: int = Field(default=5672, ge=1, le=65535)
    # Tiempo máximo de cada chequeo de /health/ready, en segundos.
    health_check_timeout_seconds: float = Field(default=2.0, gt=0, le=30)
