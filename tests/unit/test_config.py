"""Pruebas de `Settings` y de la construcción de los chequeos de readiness."""

import pytest
from pydantic import ValidationError
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import create_async_engine

from service_requests.api.deps import get_readiness_checks
from service_requests.cache.readiness import RedisCheck
from service_requests.config import Settings
from service_requests.db.readiness import PostgresCheck
from service_requests.messaging.readiness import RabbitMQCheck

SETTINGS_VARS = (
    "POSTGRES_HOST",
    "POSTGRES_PORT",
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
    "POSTGRES_DB",
    "REDIS_HOST",
    "REDIS_PORT",
    "RABBITMQ_HOST",
    "RABBITMQ_PORT",
    "RABBITMQ_USER",
    "RABBITMQ_PASSWORD",
    "RABBITMQ_VHOST",
    "RABBITMQ_PUBLISH_TIMEOUT_SECONDS",
    "CACHE_TTL_SECONDS",
    "REDIS_TIMEOUT_SECONDS",
    "OUTBOX_POLL_INTERVAL_SECONDS",
    "OUTBOX_BATCH_SIZE",
    "LOG_LEVEL",
    "HEALTH_CHECK_TIMEOUT_SECONDS",
    "WORKER_PREFETCH_COUNT",
    "MAX_RETRIES",
    "RETRY_DELAY_SECONDS",
    "HTTP_TIMEOUT_SECONDS",
    "HTTP_RETRY_ATTEMPTS",
    "HTTP_RETRY_BACKOFF_SECONDS",
    "CIRCUIT_BREAKER_FAILURE_THRESHOLD",
    "CIRCUIT_BREAKER_RECOVERY_SECONDS",
    "JSONPLACEHOLDER_BASE_URL",
    "HTTPBIN_BASE_URL",
    "INTERNAL_API_BASE_URL",
)


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    # Aísla las pruebas de variables que existan en la máquina.
    for name in SETTINGS_VARS:
        monkeypatch.delenv(name, raising=False)


def test_settings_defaults() -> None:
    settings = Settings(_env_file=None)

    assert settings.postgres_host == "localhost"
    assert settings.redis_host == "localhost"
    assert settings.rabbitmq_host == "localhost"
    assert settings.postgres_port == 5432
    assert settings.postgres_user == "solicitudes"
    assert settings.postgres_db == "solicitudes"
    assert settings.redis_port == 6379
    assert settings.rabbitmq_port == 5672
    assert settings.health_check_timeout_seconds == 2.0
    assert settings.cache_ttl_seconds == 60
    assert settings.redis_timeout_seconds == 0.5
    assert settings.outbox_poll_interval_seconds == 1.0
    assert settings.outbox_batch_size == 50
    assert settings.rabbitmq_publish_timeout_seconds == 5.0
    assert settings.rabbitmq_user == "solicitudes"
    assert settings.rabbitmq_vhost == "/"
    assert settings.log_level == "INFO"
    assert settings.worker_prefetch_count == 10
    assert settings.max_retries == 3
    assert settings.retry_delay_seconds == 5
    assert settings.http_timeout_seconds == 5.0
    assert settings.http_retry_attempts == 3
    assert settings.http_retry_backoff_seconds == 0.5
    assert settings.circuit_breaker_failure_threshold == 5
    assert settings.circuit_breaker_recovery_seconds == 30.0
    assert settings.jsonplaceholder_base_url == "https://jsonplaceholder.typicode.com"
    assert settings.httpbin_base_url == "https://httpbin.org"
    assert settings.internal_api_base_url == "http://localhost:8081"


def test_retry_delay_ms(monkeypatch: pytest.MonkeyPatch) -> None:
    assert Settings(_env_file=None).retry_delay_ms == 5000

    monkeypatch.setenv("RETRY_DELAY_SECONDS", "2")

    assert Settings(_env_file=None).retry_delay_ms == 2000


def test_settings_reads_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS_PORT", "16379")

    assert Settings(_env_file=None).redis_port == 16379


def test_settings_rejects_invalid_port(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES_PORT", "70000")

    with pytest.raises(ValidationError):
        Settings(_env_file=None)


def test_database_url_escapes_password(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES_PASSWORD", "p@ss:w/rd%")

    url = Settings(_env_file=None).database_url

    assert url.drivername == "postgresql+asyncpg"
    assert url.password == "p@ss:w/rd%"
    # En el texto la contraseña va codificada: no rompe el formato de la URL.
    assert "p%40ss%3Aw%2Frd%25@" in url.render_as_string(hide_password=False)


def test_settings_repr_hides_password(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES_PASSWORD", "super-secreta")

    assert "super-secreta" not in repr(Settings(_env_file=None))


def test_settings_ignores_unknown_vars(monkeypatch: pytest.MonkeyPatch) -> None:
    # Variable que solo usa Docker Compose.
    monkeypatch.setenv("RABBITMQ_MANAGEMENT_PORT", "15673")

    assert Settings(_env_file=None).postgres_host == "localhost"


def test_rabbitmq_url_escapes_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RABBITMQ_PASSWORD", "p@ss:w/rd%")

    url = Settings(_env_file=None).rabbitmq_url

    assert url == "amqp://solicitudes:p%40ss%3Aw%2Frd%25@localhost:5672/%2F"


def test_redis_url(monkeypatch: pytest.MonkeyPatch) -> None:
    assert Settings(_env_file=None).redis_url == "redis://localhost:6379/0"

    monkeypatch.setenv("REDIS_HOST", "cache")
    monkeypatch.setenv("REDIS_PORT", "16379")

    assert Settings(_env_file=None).redis_url == "redis://cache:16379/0"


def test_settings_repr_hides_rabbitmq_password(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("RABBITMQ_PASSWORD", "conejo-secreto")

    assert "conejo-secreto" not in repr(Settings(_env_file=None))


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("LOG_LEVEL", "verbose"),
        ("OUTBOX_BATCH_SIZE", "0"),
        ("REDIS_TIMEOUT_SECONDS", "0"),
        ("MAX_RETRIES", "-1"),
        ("WORKER_PREFETCH_COUNT", "0"),
        ("HTTP_RETRY_ATTEMPTS", "0"),
        ("RETRY_DELAY_SECONDS", "0"),
        ("HTTP_RETRY_BACKOFF_SECONDS", "-1"),
    ],
)
def test_settings_rejects_invalid_values(
    monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    monkeypatch.setenv(name, value)

    with pytest.raises(ValidationError):
        Settings(_env_file=None)


async def test_get_readiness_checks_builds_checks() -> None:
    settings = Settings(
        _env_file=None,
        postgres_host="db",
        postgres_port=15432,
        redis_host="cache",
        redis_port=16379,
        rabbitmq_host="mq",
        rabbitmq_port=15672,
        health_check_timeout_seconds=1.5,
    )

    # Ni el engine ni el cliente de Redis abren conexiones al crearse.
    engine = create_async_engine(settings.database_url)
    redis = Redis.from_url(settings.redis_url)
    try:
        checks = get_readiness_checks(settings, engine, redis)
    finally:
        await engine.dispose()
        await redis.aclose()

    assert checks == [
        PostgresCheck(engine, 1.5),
        RedisCheck(redis, 1.5),
        RabbitMQCheck(settings.rabbitmq_url, 1.5),
    ]
