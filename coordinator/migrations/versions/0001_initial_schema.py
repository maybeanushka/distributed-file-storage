"""Baseline schema matching existing DistributedFS PostgreSQL tables.

Revision ID: 0001_initial_schema
Revises:
Create Date: 2026-12-19 23:25:00
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "0001_initial_schema"
down_revision: Union[str, Sequence[str], None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "files",
        sa.Column("id", sa.String(), nullable=False),
        sa.Column("filename", sa.String(), nullable=False),
        sa.Column("size", sa.Integer(), nullable=False),
        sa.Column("node_id", sa.String(), nullable=False),
        sa.Column("uploaded_at", sa.DateTime(), nullable=True),
        sa.PrimaryKeyConstraint("id", name="files_pkey"),
    )

    op.create_table(
        "storage_nodes",
        sa.Column("id", sa.String(), nullable=False),
        sa.Column("url", sa.String(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.PrimaryKeyConstraint("id", name="storage_nodes_pkey"),
    )

    op.create_table(
        "file_replicas",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("file_id", sa.String(), nullable=False),
        sa.Column("node_id", sa.String(), nullable=False),
        sa.PrimaryKeyConstraint("id", name="file_replicas_pkey"),
    )

    op.create_table(
        "file_chunks",
        sa.Column("id", sa.String(), nullable=False),
        sa.Column("file_id", sa.String(), nullable=False),
        sa.Column("chunk_number", sa.Integer(), nullable=False),
        sa.Column("size", sa.Integer(), nullable=False),
        sa.Column("checksum", sa.String(), nullable=True),
        sa.ForeignKeyConstraint(["file_id"], ["files.id"], name="file_chunks_file_id_fkey"),
        sa.PrimaryKeyConstraint("id", name="file_chunks_pkey"),
    )
    op.create_index("ix_file_chunks_file_id", "file_chunks", ["file_id"], unique=False)
    op.create_index("ix_file_chunks_id", "file_chunks", ["id"], unique=False)

    op.create_table(
        "chunk_replicas",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("chunk_id", sa.String(), nullable=False),
        sa.Column("node_id", sa.String(), nullable=False),
        sa.Column("chunk_key", sa.String(), nullable=True),
        sa.ForeignKeyConstraint(["chunk_id"], ["file_chunks.id"], name="chunk_replicas_chunk_id_fkey"),
        sa.ForeignKeyConstraint(["node_id"], ["storage_nodes.id"], name="chunk_replicas_node_id_fkey"),
        sa.PrimaryKeyConstraint("id", name="chunk_replicas_pkey"),
    )
    op.create_index("ix_chunk_replicas_id", "chunk_replicas", ["id"], unique=False)


def downgrade() -> None:
    op.drop_index("ix_chunk_replicas_id", table_name="chunk_replicas")
    op.drop_table("chunk_replicas")

    op.drop_index("ix_file_chunks_id", table_name="file_chunks")
    op.drop_index("ix_file_chunks_file_id", table_name="file_chunks")
    op.drop_table("file_chunks")

    op.drop_table("file_replicas")
    op.drop_table("storage_nodes")
    op.drop_table("files")
