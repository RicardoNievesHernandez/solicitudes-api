"""Readiness: verifica que las dependencias de la API respondan.

Postgres ya se verifica con `SELECT 1` real (`db/readiness.py`). Redis y RabbitMQ
siguen con una conexión TCP al host/puerto; el día 3 pasan a chequeos reales
(`PING`, conexión AMQP) sin tocar el router: basta con otra implementación de
`ReadinessCheck`.
"""

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal, Protocol

CheckStatus = Literal["ok", "timeout", "unreachable", "error"]


class ReadinessCheck(Protocol):
    """Un chequeo de disponibilidad. Lanza una excepción si el servicio no responde."""

    @property
    def name(self) -> str: ...

    async def check(self) -> None: ...


@dataclass(frozen=True, slots=True)
class TcpCheck:
    """Abre (y cierra) una conexión TCP; falla si no se logra dentro del timeout."""

    name: str
    host: str
    port: int
    timeout_seconds: float

    async def check(self) -> None:
        # Deja propagar TimeoutError y OSError: quien ejecuta los chequeos los traduce.
        async with asyncio.timeout(self.timeout_seconds):
            _, writer = await asyncio.open_connection(self.host, self.port)
            writer.close()
            await writer.wait_closed()


@dataclass(frozen=True, slots=True)
class ReadinessReport:
    """Resultado de ejecutar todos los chequeos."""

    checks: dict[str, CheckStatus]

    @property
    def is_ready(self) -> bool:
        return all(status == "ok" for status in self.checks.values())


def describe(result: BaseException | None) -> CheckStatus:
    """Traduce el resultado de un chequeo a un estado sin detalles internos.

    El mensaje de la excepción no se devuelve (podría exponer hosts o IP internos).
    """
    if result is None:
        return "ok"
    # TimeoutError es subclase de OSError: se evalúa primero.
    if isinstance(result, TimeoutError):
        return "timeout"
    if isinstance(result, OSError):
        return "unreachable"
    return "error"


async def run_readiness_checks(checks: Sequence[ReadinessCheck]) -> ReadinessReport:
    """Ejecuta los chequeos en paralelo; cada uno aplica su propio timeout."""
    results = await asyncio.gather(
        *(check.check() for check in checks), return_exceptions=True
    )
    return ReadinessReport(
        checks={
            check.name: describe(result)
            for check, result in zip(checks, results, strict=True)
        }
    )
