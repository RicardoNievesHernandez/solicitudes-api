"""Pruebas de `get_session` (commit/rollback) con una sesión falsa."""

from typing import Any, Self, cast

import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from service_requests.api.deps import get_session


class FakeSession:
    """Registra si se llamó a commit o rollback."""

    def __init__(self) -> None:
        self.committed = False
        self.rolled_back = False

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        return None

    async def commit(self) -> None:
        self.committed = True

    async def rollback(self) -> None:
        self.rolled_back = True


def fake_sessionmaker(session: FakeSession) -> async_sessionmaker[AsyncSession]:
    def factory() -> Any:
        return session

    return cast(async_sessionmaker[AsyncSession], factory)


async def test_get_session_commits_on_success() -> None:
    session = FakeSession()
    generator = get_session(fake_sessionmaker(session))

    assert await anext(generator) is session
    with pytest.raises(StopAsyncIteration):
        await anext(generator)

    assert session.committed
    assert not session.rolled_back


async def test_get_session_rolls_back_and_reraises() -> None:
    session = FakeSession()
    generator = get_session(fake_sessionmaker(session))
    await anext(generator)

    with pytest.raises(ValueError, match="falla"):
        await generator.athrow(ValueError("falla"))

    assert session.rolled_back
    assert not session.committed
