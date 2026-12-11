"""PostgresCheck, sesión por request (commit/rollback) y CHECK de estado."""

import pytest
from sqlalchemy import delete, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from service_requests.api.deps import get_session
from service_requests.db.models import RequestType
from service_requests.db.readiness import PostgresCheck

pytestmark = pytest.mark.integration

TEST_CODE = "TEST_SESSION_TYPE"


async def test_postgres_check_ok(engine: AsyncEngine) -> None:
    await PostgresCheck(engine, 2).check()


async def test_status_check_rejects_invalid_value(engine: AsyncEngine) -> None:
    with pytest.raises(IntegrityError):
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO service_requests (id, type_code, payload, status) "
                    "VALUES (gen_random_uuid(), 'DOCUMENT_PROCESSING', '{}', 'BOGUS')"
                )
            )


async def _exists(sessionmaker: async_sessionmaker[AsyncSession]) -> bool:
    async with sessionmaker() as session:
        return await session.get(RequestType, TEST_CODE) is not None


async def test_session_commit_persists(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    generator = get_session(sessionmaker)
    session = await anext(generator)
    session.add(RequestType(code=TEST_CODE, name="Test"))
    with pytest.raises(StopAsyncIteration):
        await anext(generator)

    try:
        assert await _exists(sessionmaker)
    finally:
        async with sessionmaker.begin() as cleanup:
            await cleanup.execute(
                delete(RequestType).where(RequestType.code == TEST_CODE)
            )


async def test_session_rollback_discards(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    generator = get_session(sessionmaker)
    session = await anext(generator)
    session.add(RequestType(code=TEST_CODE, name="Test"))
    await session.flush()

    with pytest.raises(RuntimeError):
        await generator.athrow(RuntimeError("falla"))

    assert not await _exists(sessionmaker)
