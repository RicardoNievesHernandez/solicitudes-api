"""Pruebas de `TcpCheck` contra sockets locales (sin Docker ni red externa)."""

import asyncio
import socket

import pytest

from service_requests.services.readiness import TcpCheck


async def test_tcp_check_succeeds_against_listening_port() -> None:
    async def handle(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        await TcpCheck("local", "127.0.0.1", port, timeout_seconds=2).check()
    finally:
        server.close()
        await server.wait_closed()


def _free_port() -> int:
    """Puerto que estuvo libre: se abre y se cierra un socket para obtenerlo."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
    return port


async def test_tcp_check_raises_oserror_on_closed_port() -> None:
    # Timeout amplio: en Windows el rechazo en localhost puede tardar ~2 s.
    check = TcpCheck("closed", "127.0.0.1", _free_port(), timeout_seconds=5)

    with pytest.raises(OSError):
        await check.check()


async def test_tcp_check_raises_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    async def never_connects(
        host: str, port: int
    ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        await asyncio.Event().wait()
        raise AssertionError("no debería llegar aquí")

    # `TcpCheck` usa `asyncio.open_connection`; se sustituye solo durante la prueba.
    monkeypatch.setattr(asyncio, "open_connection", never_connects)
    check = TcpCheck("slow", "127.0.0.1", 1, timeout_seconds=0.05)

    with pytest.raises(TimeoutError):
        await check.check()
