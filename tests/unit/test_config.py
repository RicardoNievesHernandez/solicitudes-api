"""Pruebas de `Settings` y de la construcción de los chequeos de readiness."""

import pytest
from pydantic import ValidationError

from service_requests.api.deps import get_readiness_checks
from service_requests.config import Settings
from service_requests.services.readiness import TcpCheck

SETTINGS_VARS = (
    "POSTGRES_HOST",
    "POSTGRES_PORT",
    "REDIS_HOST",
    "REDIS_PORT",
    "RABBITMQ_HOST",
    "RABBITMQ_PORT",
    "HEALTH_CHECK_TIMEOUT_SECONDS",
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
    assert settings.redis_port == 6379
    assert settings.rabbitmq_port == 5672
    assert settings.health_check_timeout_seconds == 2.0


def test_settings_reads_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS_PORT", "16379")

    assert Settings(_env_file=None).redis_port == 16379


def test_settings_rejects_invalid_port(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES_PORT", "70000")

    with pytest.raises(ValidationError):
        Settings(_env_file=None)


def test_settings_ignores_unknown_vars(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES_USER", "x")

    assert Settings(_env_file=None).postgres_host == "localhost"


def test_get_readiness_checks_builds_tcp_checks() -> None:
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

    checks = get_readiness_checks(settings)

    assert checks == [
        TcpCheck("postgres", "db", 15432, 1.5),
        TcpCheck("redis", "cache", 16379, 1.5),
        TcpCheck("rabbitmq", "mq", 15672, 1.5),
    ]
