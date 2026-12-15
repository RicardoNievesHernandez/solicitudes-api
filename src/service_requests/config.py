"""Configuración de la aplicación, leída solo de variables de entorno (o de `.env`)."""

from typing import Literal
from urllib.parse import quote

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import URL


class Settings(BaseSettings):
    """Variables de entorno que usan la API, el outbox relay y el worker.

    `extra="ignore"`: `.env` también trae variables que solo usa Docker Compose
    (por ejemplo, `RABBITMQ_MANAGEMENT_PORT` o las `MOCK_*` de la API interna
    simulada) y no deben romper la carga de `Settings`.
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
    # Segundos que vive cada entrada del cache.
    cache_ttl_seconds: int = Field(default=60, ge=1, le=86_400)
    # Timeout de conexión y de lectura con Redis: corto para degradar rápido.
    redis_timeout_seconds: float = Field(default=0.5, gt=0, le=10)

    rabbitmq_host: str = "localhost"
    rabbitmq_port: int = Field(default=5672, ge=1, le=65535)
    rabbitmq_user: str = "solicitudes"
    # Mismo valor que Docker Compose (solo desarrollo).
    rabbitmq_password: SecretStr = SecretStr("solicitudes")
    rabbitmq_vhost: str = "/"
    # Tiempo máximo para que RabbitMQ confirme cada mensaje publicado.
    rabbitmq_publish_timeout_seconds: float = Field(default=5.0, gt=0, le=60)

    # Outbox relay: cada cuánto busca eventos pendientes y cuántos toma por lote.
    outbox_poll_interval_seconds: float = Field(default=1.0, gt=0, le=60)
    outbox_batch_size: int = Field(default=50, ge=1, le=1000)

    # --- Worker ---
    # Mensajes sin ack que RabbitMQ entrega a la vez; también es la concurrencia
    # del worker.
    worker_prefetch_count: int = Field(default=10, ge=1, le=1000)
    # Reintentos por cola antes de mandar el mensaje a la DLQ
    # (intentos totales = MAX_RETRIES + 1).
    max_retries: int = Field(default=3, ge=0, le=20)
    # Retardo de cada reintento = TTL de la cola service_requests.process.retry.
    retry_delay_seconds: int = Field(default=5, ge=1, le=3600)

    # --- HTTP saliente (APIs externas e interna) ---
    http_timeout_seconds: float = Field(default=5.0, gt=0, le=60)
    # Intentos por llamada (incluye el primero).
    http_retry_attempts: int = Field(default=3, ge=1, le=10)
    # Multiplicador del backoff exponencial entre intentos (0 = sin espera).
    http_retry_backoff_seconds: float = Field(default=0.5, ge=0, le=10)
    # Fallos seguidos que abren el circuito y segundos que permanece abierto.
    circuit_breaker_failure_threshold: int = Field(default=5, ge=1, le=100)
    circuit_breaker_recovery_seconds: float = Field(default=30.0, gt=0, le=3600)

    jsonplaceholder_base_url: str = "https://jsonplaceholder.typicode.com"
    httpbin_base_url: str = "https://httpbin.org"
    # Desde el host; dentro de Docker Compose es http://mock-internal-api:8000.
    internal_api_base_url: str = "http://localhost:8081"

    # Tiempo máximo de cada chequeo de /health/ready, en segundos.
    health_check_timeout_seconds: float = Field(default=2.0, gt=0, le=30)

    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"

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

    @property
    def redis_url(self) -> str:
        """`redis://host:port/0` (sin contraseña: el Redis local no la usa)."""
        return f"redis://{self.redis_host}:{self.redis_port}/0"

    @property
    def rabbitmq_url(self) -> str:
        """URL AMQP con usuario, contraseña y vhost escapados ("/" queda como %2F).

        Contiene la contraseña: nunca se loguea.
        """
        user = quote(self.rabbitmq_user, safe="")
        password = quote(self.rabbitmq_password.get_secret_value(), safe="")
        vhost = quote(self.rabbitmq_vhost, safe="")
        host = f"{self.rabbitmq_host}:{self.rabbitmq_port}"
        return f"amqp://{user}:{password}@{host}/{vhost}"

    @property
    def retry_delay_ms(self) -> int:
        """TTL de la cola de reintento en milisegundos (`x-message-ttl`)."""
        return self.retry_delay_seconds * 1000
