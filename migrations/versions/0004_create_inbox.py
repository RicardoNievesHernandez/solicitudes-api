"""create inbox

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-14 21:06:52.840716

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0004"
down_revision: str | Sequence[str] | None = "0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Crea `inbox`: mensajes ya procesados con resultado final (idempotencia)."""
    op.create_table(
        "inbox",
        sa.Column("message_id", sa.String(length=255), nullable=False),
        sa.Column(
            "processed_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("message_id", name=op.f("pk_inbox")),
    )


def downgrade() -> None:
    """Borra `inbox` (se pierde el registro de idempotencia de mensajes viejos)."""
    op.drop_table("inbox")
