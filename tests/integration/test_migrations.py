"""Migraciones contra Postgres real: ida y vuelta, drift y nombres del esquema."""

import pytest
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic_helpers import alembic_config, run_alembic
from sqlalchemy import Connection, inspect, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from service_requests.db.models import Base

pytestmark = pytest.mark.integration

BUSINESS_TABLES = {"request_types", "service_requests", "outbox", "inbox"}


async def _tables(connection: AsyncConnection) -> set[str]:
    return set(await connection.run_sync(lambda sync: inspect(sync).get_table_names()))


async def _seed_count(connection: AsyncConnection) -> int:
    return int(await connection.scalar(text("SELECT count(*) FROM request_types")))


async def test_upgrade_downgrade_upgrade(engine: AsyncEngine) -> None:
    async with engine.begin() as connection:
        assert await _tables(connection) >= BUSINESS_TABLES
        assert await _seed_count(connection) == 4

    async with engine.begin() as connection:
        await run_alembic(connection, alembic_config(), command.downgrade, "base")
    async with engine.connect() as connection:
        assert await _tables(connection) == {"alembic_version"}
        versions = await connection.scalar(text("SELECT count(*) FROM alembic_version"))
        assert versions == 0

    async with engine.begin() as connection:
        await run_alembic(connection, alembic_config(), command.upgrade, "head")
    async with engine.connect() as connection:
        assert await _tables(connection) >= BUSINESS_TABLES
        assert await _seed_count(connection) == 4
        version = await connection.scalar(
            text("SELECT version_num FROM alembic_version")
        )
        assert version == "0004"


async def test_models_match_migrations(engine: AsyncEngine) -> None:
    def diff(sync_connection: Connection) -> list[object]:
        context = MigrationContext.configure(sync_connection)
        return list(compare_metadata(context, Base.metadata))

    async with engine.connect() as connection:
        assert await connection.run_sync(diff) == []


async def test_schema_constraint_names(engine: AsyncEngine) -> None:
    def names(sync_connection: Connection) -> set[str]:
        inspector = inspect(sync_connection)
        found: set[str] = set()
        for table in BUSINESS_TABLES:
            found |= {c["name"] or "" for c in inspector.get_check_constraints(table)}
            found |= {fk["name"] or "" for fk in inspector.get_foreign_keys(table)}
            found |= {ix["name"] or "" for ix in inspector.get_indexes(table)}
        return found

    async with engine.connect() as connection:
        found = await connection.run_sync(names)

    assert {
        "ck_service_requests_service_request_status",
        "fk_service_requests_type_code_request_types",
        "ix_service_requests_status_created_at",
        "ix_outbox_unpublished",
    } <= found


async def test_outbox_request_id_column(engine: AsyncEngine) -> None:
    def columns(sync_connection: Connection) -> dict[str, dict[str, object]]:
        return {
            c["name"]: dict(c) for c in inspect(sync_connection).get_columns("outbox")
        }

    async with engine.connect() as connection:
        found = await connection.run_sync(columns)

    request_id = found["request_id"]
    assert request_id["nullable"] is True
    assert str(request_id["type"]) == "VARCHAR(64)"


async def test_inbox_table(engine: AsyncEngine) -> None:
    def describe(
        sync_connection: Connection,
    ) -> tuple[dict[str, dict[str, object]], dict[str, object]]:
        inspector = inspect(sync_connection)
        columns = {c["name"]: dict(c) for c in inspector.get_columns("inbox")}
        return columns, dict(inspector.get_pk_constraint("inbox"))

    async with engine.connect() as connection:
        columns, pk = await connection.run_sync(describe)

    assert pk["name"] == "pk_inbox"
    assert pk["constrained_columns"] == ["message_id"]
    assert str(columns["message_id"]["type"]) == "VARCHAR(255)"
    processed_at = columns["processed_at"]
    assert str(processed_at["type"]) == "TIMESTAMP"
    assert getattr(processed_at["type"], "timezone", False) is True
    assert processed_at["nullable"] is False
    assert processed_at["default"] == "now()"
