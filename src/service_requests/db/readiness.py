"""Chequeo de readiness de PostgreSQL con una consulta real."""

import asyncio
from dataclasses import dataclass

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine


@dataclass(frozen=True, slots=True)
class PostgresCheck:
    """Ejecuta `SELECT 1` con un timeout. Cumple el Protocol `ReadinessCheck`."""

    engine: AsyncEngine
    timeout_seconds: float
    name: str = "postgres"

    async def check(self) -> None:
        # Deja propagar las excepciones: quien ejecuta los chequeos las traduce.
        async with asyncio.timeout(self.timeout_seconds):
            async with self.engine.connect() as connection:
                await connection.execute(text("SELECT 1"))
