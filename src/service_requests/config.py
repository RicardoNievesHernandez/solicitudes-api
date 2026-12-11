"""Configuración de la aplicación, leída solo de variables de entorno (o de `.env`)."""

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import URL


class Settings(BaseSettings):
    """Variables de entorno que usa la aplicación.

    `extra="ignore"`: `.env` también trae variables que solo usa Docker Compose
    (por ejemplo, las credenciales de RabbitMQ) y no deben romper la carga de
    `Settings`.
    """

    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    postgres_host: str = "localhost"
    postgres_port: int = Field(default=5432, ge=1, le=65535)
    postgres_user: str = "solicitudes"
    # SecretStr: la contraseña no aparece en repr(settings) ni en logs.
    # El valor por defecto es el mismo de Docker Compose (solo desarrollo).
    postgres_password: SecretStr = SecretStr("solicitudes")
    postgres_db: str = "solicitudes"
    redis_host: str = "localhost"
    redis_port: int = Field(default=6379, ge=1, le=65535)
    rabbitmq_host: str = "localhost"
    rabbitmq_port: int = Field(default=5672, ge=1, le=65535)
    # Tiempo máximo de cada chequeo de /health/ready, en segundos.
    health_check_timeout_seconds: float = Field(default=2.0, gt=0, le=30)

    @property
    def database_url(self) -> URL:
        """URL async de SQLAlchemy.

        `URL.create` escapa los caracteres especiales de la contraseña. Ojo:
        `str(url)` la oculta (`***`); para obtener el texto completo usa
        `url.render_as_string(hide_password=False)`.
        """
        return URL.create(
            drivername="postgresql+asyncpg",
            username=self.postgres_user,
            password=self.postgres_password.get_secret_value(),
            host=self.postgres_host,
            port=self.postgres_port,
            database=self.postgres_db,
        )
