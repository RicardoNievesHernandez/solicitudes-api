"""Helpers para correr comandos de Alembic desde las pruebas de integración."""

from collections.abc import Callable
from pathlib import Path
from typing import Any

from alembic.config import Config
from sqlalchemy import Connection
from sqlalchemy.ext.asyncio import AsyncConnection

ROOT = Path(__file__).resolve().parents[2]


def alembic_config() -> Config:
    """Configuración de Alembic del proyecto, sin tocar el logging de pytest."""
    config = Config(str(ROOT / "alembic.ini"))
    config.attributes["configure_logger"] = False
    return config


async def run_alembic(
    connection: AsyncConnection,
    config: Config,
    fn: Callable[..., Any],
    *args: Any,
) -> None:
    """Corre un comando de Alembic sobre una conexión ya abierta (async).

    `env.py` usa la conexión de `config.attributes["connection"]` en lugar de
    crear su propio engine.
    """

    def run(sync_connection: Connection) -> None:
        config.attributes["connection"] = sync_connection
        fn(config, *args)

    await connection.run_sync(run)
