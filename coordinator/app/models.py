from datetime import datetime
from sqlalchemy import (
    BigInteger,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    String,
    UniqueConstraint,
)
from sqlalchemy.orm import relationship
from app.database import Base


class FileMetadata(Base):
    __tablename__ = "files"

    id = Column(String, primary_key=True)
    filename = Column(String, nullable=False)
    size = Column(BigInteger, nullable=False)
    node_id = Column(String, nullable=False)
    status = Column(String, nullable=False, default="active", server_default="active", index=True)
    uploaded_at = Column(DateTime, default=datetime.utcnow)


class StorageNode(Base):
    __tablename__ = "storage_nodes"
    __table_args__ = (
        UniqueConstraint("url", name="uq_storage_nodes_url"),
    )

    id = Column(String, primary_key=True)
    url = Column(String, nullable=False)
    status = Column(String, nullable=False, default="active")


class FileReplica(Base):
    __tablename__ = "file_replicas"

    id = Column(Integer, primary_key=True, autoincrement=True)
    file_id = Column(String, nullable=False)
    node_id = Column(String, nullable=False)


class FileChunk(Base):
    __tablename__ = "file_chunks"
    __table_args__ = (
        UniqueConstraint(
            "file_id",
            "chunk_number",
            name="uq_file_chunks_file_id_chunk_number",
        ),
    )

    id = Column(String, primary_key=True, index=True)
    file_id = Column(
        String,
        ForeignKey("files.id", name="file_chunks_file_id_fkey", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    chunk_number = Column(Integer, nullable=False)
    size = Column(BigInteger, nullable=False)
    checksum = Column(String, nullable=True)

    replicas = relationship(
        "ChunkReplica",
        back_populates="chunk",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )


class ChunkReplica(Base):
    __tablename__ = "chunk_replicas"
    __table_args__ = (
        UniqueConstraint(
            "chunk_id",
            "node_id",
            name="uq_chunk_replicas_chunk_id_node_id",
        ),
    )

    id = Column(Integer, primary_key=True, index=True)
    chunk_id = Column(
        String,
        ForeignKey("file_chunks.id", name="chunk_replicas_chunk_id_fkey", ondelete="CASCADE"),
        nullable=False,
    )
    node_id = Column(
        String,
        ForeignKey("storage_nodes.id", name="chunk_replicas_node_id_fkey", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    chunk_key = Column(String, nullable=True)

    chunk = relationship("FileChunk", back_populates="replicas")
