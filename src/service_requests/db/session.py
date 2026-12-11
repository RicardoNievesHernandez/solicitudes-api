"""Engine async y fábrica de sesiones de SQLAlchemy."""

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from service_requests.config import Settings


def create_engine(settings: Settings) -> AsyncEngine:
    """Crea el engine; no abre conexiones hasta el primer uso.

    `pool_pre_ping=True`: antes de usar una conexión del pool verifica que siga
    viva (p. ej. tras reiniciar Postgres) y la reemplaza si no.
    """
    return create_async_engine(settings.database_url, pool_pre_ping=True)


def create_sessionmaker(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Fábrica de sesiones.

    `expire_on_commit=False`: los objetos siguen legibles tras el commit (en
    async no hay carga perezosa que los vuelva a leer).
    """
    return async_sessionmaker(engine, expire_on_commit=False)
