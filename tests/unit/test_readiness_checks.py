"""Pruebas de `RedisCheck` y `RabbitMQCheck` sin Docker: traducción de errores."""

import asyncio
import socket
import time
from typing import Any, cast

import aio_pika
import pytest
import redis.exceptions
from redis.asyncio import Redis

from service_requests.cache.readiness import RedisCheck
from service_requests.cache.redis_cache import create_redis_client
from service_requests.config import Settings
from service_requests.messaging.readiness import RabbitMQCheck
from service_requests.services.readiness import describe


def _free_port() -> int:
    """Puerto que estuvo libre: se abre y se cierra un socket para obtenerlo."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
    return port


class FakePingClient:
    def __init__(self, error: BaseException | None = None) -> None:
        self.error = error

    async def ping(self) -> bool:
        if self.error is not None:
            raise self.error
        return True


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (None, "ok"),
        (redis.exceptions.TimeoutError("slow"), "timeout"),
        (redis.exceptions.ConnectionError("down"), "unreachable"),
    ],
    ids=["ok", "timeout", "connection"],
)
async def test_redis_check_ok_and_translates(
    error: BaseException | None, expected: str
) -> None:
    check = RedisCheck(cast(Redis, FakePingClient(error)), timeout_seconds=1)

    try:
        await check.check()
        result: BaseException | None = None
    except Exception as exc:
        result = exc

    assert describe(result) == expected
    if result is not None:
        assert result.__cause__ is error


async def test_redis_check_real_client_closed_port() -> None:
    settings = Settings(_env_file=None, redis_host="127.0.0.1", redis_port=_free_port())
    client = create_redis_client(settings)
    check = RedisCheck(client, timeout_seconds=1.5)
    start = time.perf_counter()
    try:
        with pytest.raises(OSError) as exc_info:
            await check.check()
    finally:
        await client.aclose()

    assert describe(exc_info.value) in {"unreachable", "timeout"}
    assert time.perf_counter() - start < 2


async def test_rabbitmq_check_closed_port() -> None:
    # Timeout amplio: en Windows el rechazo en localhost puede tardar ~2 s.
    check = RabbitMQCheck(f"amqp://u:p@127.0.0.1:{_free_port()}/%2F", 5)

    with pytest.raises(OSError) as exc_info:
        await check.check()

    assert describe(exc_info.value) in {"unreachable", "timeout"}


async def test_rabbitmq_check_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    async def never_connects(*args: Any, **kwargs: Any) -> None:
        await asyncio.Event().wait()

    monkeypatch.setattr(aio_pika, "connect", never_connects)

    with pytest.raises(TimeoutError):
        await RabbitMQCheck("amqp://u:p@mq/%2F", 0.05).check()


async def test_rabbitmq_check_closes_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FakeConnection:
        closed = False

        async def close(self) -> None:
            self.closed = True

    connection = FakeConnection()

    async def fake_connect(*args: Any, **kwargs: Any) -> FakeConnection:
        return connection

    monkeypatch.setattr(aio_pika, "connect", fake_connect)

    await RabbitMQCheck("amqp://u:p@mq/%2F", 1).check()

    assert connection.closed


def test_rabbitmq_check_repr_hides_url() -> None:
    check = RabbitMQCheck("amqp://u:muy-secreta@mq:5672/%2F", 1)

    assert "muy-secreta" not in repr(check)
