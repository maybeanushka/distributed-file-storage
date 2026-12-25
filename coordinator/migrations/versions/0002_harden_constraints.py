"""Harden constraints, FK cascade rules, node_id index, and BigInteger sizes.

Revision ID: 0002_harden_constraints
Revises: 0001_initial_schema
Create Date: 2026-12-19 23:25:00
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "0002_harden_constraints"
down_revision: Union[str, Sequence[str], None] = "0001_initial_schema"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

INT32_MAX = 2_147_483_647


def _run_preflight_checks() -> None:
    """Abort safely with no data modification if duplicates or orphans exist."""
    conn = op.get_bind()

    checks = [
        (
            "duplicate file_chunks (file_id, chunk_number)",
            """
            SELECT COUNT(*) FROM (
                SELECT file_id, chunk_number
                FROM file_chunks
                GROUP BY file_id, chunk_number
                HAVING COUNT(*) > 1
            ) sub
            """,
        ),
        (
            "duplicate chunk_replicas (chunk_id, node_id)",
            """
            SELECT COUNT(*) FROM (
                SELECT chunk_id, node_id
                FROM chunk_replicas
                GROUP BY chunk_id, node_id
                HAVING COUNT(*) > 1
            ) sub
            """,
        ),
        (
            "duplicate storage_nodes (url)",
            """
            SELECT COUNT(*) FROM (
                SELECT url
                FROM storage_nodes
                GROUP BY url
                HAVING COUNT(*) > 1
            ) sub
            """,
        ),
        (
            "orphaned file_chunks.file_id references",
            """
            SELECT COUNT(*) FROM file_chunks fc
            LEFT JOIN files f ON f.id = fc.file_id
            WHERE f.id IS NULL
            """,
        ),
        (
            "orphaned chunk_replicas.chunk_id references",
            """
            SELECT COUNT(*) FROM chunk_replicas cr
            LEFT JOIN file_chunks fc ON fc.id = cr.chunk_id
            WHERE fc.id IS NULL
            """,
        ),
        (
            "orphaned chunk_replicas.node_id references",
            """
            SELECT COUNT(*) FROM chunk_replicas cr
            LEFT JOIN storage_nodes sn ON sn.id = cr.node_id
            WHERE sn.id IS NULL
            """,
        ),
    ]

    problems = []
    for label, sql in checks:
        count = conn.execute(sa.text(sql)).scalar()
        if count:
            problems.append(f"{label}: {count}")

    if problems:
        details = "; ".join(problems)
        raise RuntimeError(
            f"Pre-flight integrity check failed. Migration aborted without changing data: {details}"
        )


def upgrade() -> None:
    _run_preflight_checks()

    # Widen byte-size columns to 64-bit BIGINT (lossless)
    op.alter_column(
        "files",
        "size",
        existing_type=sa.Integer(),
        type_=sa.BigInteger(),
        existing_nullable=False,
    )
    op.alter_column(
        "file_chunks",
        "size",
        existing_type=sa.Integer(),
        type_=sa.BigInteger(),
        existing_nullable=False,
    )

    # Unique constraints
    op.create_unique_constraint(
        "uq_file_chunks_file_id_chunk_number",
        "file_chunks",
        ["file_id", "chunk_number"],
    )
    op.create_unique_constraint(
        "uq_chunk_replicas_chunk_id_node_id",
        "chunk_replicas",
        ["chunk_id", "node_id"],
    )
    op.create_unique_constraint(
        "uq_storage_nodes_url",
        "storage_nodes",
        ["url"],
    )

    # Explicit index for node-based replica lookups
    op.create_index(
        "ix_chunk_replicas_node_id",
        "chunk_replicas",
        ["node_id"],
        unique=False,
    )

    # Recreate foreign keys with explicit ON DELETE behavior
    op.drop_constraint("file_chunks_file_id_fkey", "file_chunks", type_="foreignkey")
    op.create_foreign_key(
        "file_chunks_file_id_fkey",
        "file_chunks",
        "files",
        ["file_id"],
        ["id"],
        ondelete="CASCADE",
    )

    op.drop_constraint("chunk_replicas_chunk_id_fkey", "chunk_replicas", type_="foreignkey")
    op.create_foreign_key(
        "chunk_replicas_chunk_id_fkey",
        "chunk_replicas",
        "file_chunks",
        ["chunk_id"],
        ["id"],
        ondelete="CASCADE",
    )

    op.drop_constraint("chunk_replicas_node_id_fkey", "chunk_replicas", type_="foreignkey")
    op.create_foreign_key(
        "chunk_replicas_node_id_fkey",
        "chunk_replicas",
        "storage_nodes",
        ["node_id"],
        ["id"],
        ondelete="RESTRICT",
    )


def downgrade() -> None:
    conn = op.get_bind()
    max_file_size = conn.execute(sa.text("SELECT COALESCE(MAX(size), 0) FROM files")).scalar()
    max_chunk_size = conn.execute(sa.text("SELECT COALESCE(MAX(size), 0) FROM file_chunks")).scalar()

    if max_file_size > INT32_MAX or max_chunk_size > INT32_MAX:
        raise RuntimeError(
            "Cannot downgrade size columns to INTEGER: values exceed 32-bit INT limit "
            f"(max files.size={max_file_size}, max file_chunks.size={max_chunk_size})."
        )

    # Restore original foreign keys without ON DELETE actions
    op.drop_constraint("chunk_replicas_node_id_fkey", "chunk_replicas", type_="foreignkey")
    op.create_foreign_key(
        "chunk_replicas_node_id_fkey",
        "chunk_replicas",
        "storage_nodes",
        ["node_id"],
        ["id"],
    )

    op.drop_constraint("chunk_replicas_chunk_id_fkey", "chunk_replicas", type_="foreignkey")
    op.create_foreign_key(
        "chunk_replicas_chunk_id_fkey",
        "chunk_replicas",
        "file_chunks",
        ["chunk_id"],
        ["id"],
    )

    op.drop_constraint("file_chunks_file_id_fkey", "file_chunks", type_="foreignkey")
    op.create_foreign_key(
        "file_chunks_file_id_fkey",
        "file_chunks",
        "files",
        ["file_id"],
        ["id"],
    )

    op.drop_index("ix_chunk_replicas_node_id", table_name="chunk_replicas")

    op.drop_constraint("uq_storage_nodes_url", "storage_nodes", type_="unique")
    op.drop_constraint("uq_chunk_replicas_chunk_id_node_id", "chunk_replicas", type_="unique")
    op.drop_constraint("uq_file_chunks_file_id_chunk_number", "file_chunks", type_="unique")

    op.alter_column(
        "file_chunks",
        "size",
        existing_type=sa.BigInteger(),
        type_=sa.Integer(),
        existing_nullable=False,
    )
    op.alter_column(
        "files",
        "size",
        existing_type=sa.BigInteger(),
        type_=sa.Integer(),
        existing_nullable=False,
    )
