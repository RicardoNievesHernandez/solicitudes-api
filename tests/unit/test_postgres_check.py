"""Pruebas de `PostgresCheck` sin Docker: puerto cerrado y timeout."""

import asyncio
import socket
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import cast

import pytest
from sqlalchemy import URL
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from service_requests.db.readiness import PostgresCheck
from service_requests.services.readiness import describe


def _free_port() -> int:
    """Puerto que estuvo libre: se abre y se cierra un socket para obtenerlo."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
    return port


def _engine(port: int) -> AsyncEngine:
    url = URL.create(
        "postgresql+asyncpg",
        username="x",
        password="x",
        host="127.0.0.1",
        port=port,
        database="x",
    )
    return create_async_engine(url)


async def test_postgres_check_fails_on_closed_port() -> None:
    engine = _engine(_free_port())
    # Timeout amplio: en Windows el rechazo en localhost puede tardar ~2 s.
    check = PostgresCheck(engine, timeout_seconds=5)
    try:
        with pytest.raises(OSError) as exc_info:
            await check.check()
    finally:
        await engine.dispose()

    # asyncpg lanza ConnectionRefusedError y SQLAlchemy lo deja pasar sin
    # envolverlo: /health/ready lo reporta como "unreachable".
    assert describe(exc_info.value) == "unreachable"


class NeverConnectsEngine:
    """Engine falso cuya conexión nunca termina de abrirse."""

    @asynccontextmanager
    async def connect(self) -> AsyncIterator[None]:
        await asyncio.Event().wait()
        yield


async def test_postgres_check_times_out() -> None:
    engine = cast(AsyncEngine, NeverConnectsEngine())
    check = PostgresCheck(engine, timeout_seconds=0.05)

    with pytest.raises(TimeoutError):
        await check.check()
