"""Entorno de Alembic (plantilla async).

La URL de la base de datos sale de `Settings` (variables `POSTGRES_*`), nunca de
`alembic.ini`. Las pruebas pueden inyectar su propia conexión en
`config.attributes["connection"]`.
"""

import asyncio
from logging.config import fileConfig

from alembic import context
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import create_async_engine

from service_requests.config import Settings
from service_requests.db.models import Base

config = context.config

# Configura el logging desde alembic.ini. Las pruebas lo desactivan para no
# reconfigurar el logging de pytest.
if config.config_file_name is not None and config.attributes.get(
    "configure_logger", True
):
    fileConfig(config.config_file_name, disable_existing_loggers=False)

# Metadata de los modelos: la usa `--autogenerate` y `alembic check`.
target_metadata = Base.metadata


def run_migrations_offline() -> None:
    """Modo offline: genera el SQL sin conectarse a la base de datos."""
    url = Settings().database_url.render_as_string(hide_password=False)
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )

    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection: Connection) -> None:
    context.configure(connection=connection, target_metadata=target_metadata)

    with context.begin_transaction():
        context.run_migrations()


async def run_async_migrations() -> None:
    """Crea un engine async con la URL de `Settings` y corre las migraciones.

    Se usa el objeto `URL` directamente: la contraseña nunca se convierte a texto.
    """
    engine = create_async_engine(Settings().database_url, poolclass=pool.NullPool)
    async with engine.connect() as connection:
        await connection.run_sync(do_run_migrations)
    await engine.dispose()


def run_migrations_online() -> None:
    """Modo online: corre las migraciones contra la base de datos."""
    # Si quien invoca ya trae una conexión (pruebas), se usa esa: asyncio.run()
    # no puede llamarse dentro de un event loop en marcha.
    connection = config.attributes.get("connection")
    if connection is not None:
        do_run_migrations(connection)
    else:
        asyncio.run(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
