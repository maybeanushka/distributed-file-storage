"""Add non-destructive files.status column for safe deletion tombstones.

Revision ID: 0003_add_file_status
Revises: 0002_harden_constraints
Create Date: 2026-12-22 19:50:00
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "0003_add_file_status"
down_revision: Union[str, Sequence[str], None] = "0002_harden_constraints"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "files",
        sa.Column(
            "status",
            sa.String(),
            nullable=False,
            server_default="active",
        ),
    )
    op.create_index("ix_files_status", "files", ["status"], unique=False)


def downgrade() -> None:
    op.drop_index("ix_files_status", table_name="files")
    op.drop_column("files", "status")
