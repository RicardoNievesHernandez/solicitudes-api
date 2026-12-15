"""add outbox request id

Revision ID: 0003
Revises: 0002
Create Date: 2026-12-10 20:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0003"
down_revision: str | Sequence[str] | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Agrega `outbox.request_id`: el X-Request-ID que originó el evento."""
    op.add_column(
        "outbox", sa.Column("request_id", sa.String(length=64), nullable=True)
    )


def downgrade() -> None:
    """Quita la columna (solo se pierde el request_id de los eventos)."""
    op.drop_column("outbox", "request_id")
