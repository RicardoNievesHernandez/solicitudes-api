"""seed request types

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-10 18:10:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0002"
down_revision: str | Sequence[str] | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# Tabla ligera local: la migración no importa los modelos, así queda congelada
# aunque los modelos cambien después.
request_types = sa.table(
    "request_types",
    sa.column("code", sa.String),
    sa.column("name", sa.String),
    sa.column("description", sa.Text),
    sa.column("is_active", sa.Boolean),
)

SEED = [
    {
        "code": "DOCUMENT_PROCESSING",
        "name": "Document processing",
        "description": "Extract and validate data from a document",
        "is_active": True,
    },
    {
        "code": "ORDER_PROCESSING",
        "name": "Order processing",
        "description": "Validate and register a customer order",
        "is_active": True,
    },
    {
        "code": "DATA_ENRICHMENT",
        "name": "Data enrichment",
        "description": "Enrich a record with external data",
        "is_active": True,
    },
    {
        "code": "LEGACY_IMPORT",
        "name": "Legacy import",
        "description": "Deprecated import from the legacy system",
        "is_active": False,
    },
]

CODES = [row["code"] for row in SEED]


def upgrade() -> None:
    """Inserta el catálogo inicial de tipos de solicitud."""
    op.bulk_insert(request_types, SEED)


def downgrade() -> None:
    """Borra solo los tipos de la semilla.

    Falla por la FK (RESTRICT) si hay solicitudes que los usan: no se borran
    datos de negocio en silencio.
    """
    op.execute(request_types.delete().where(request_types.c.code.in_(CODES)))
