"""Streams, sealed traces and their immutable source turns."""

from __future__ import annotations

from datetime import datetime

from nonebot_plugin_orm import Model
from sqlalchemy import (
    JSON,
    BigInteger,
    DateTime,
    ForeignKey,
    Index,
    String,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column

from ..traces import TurnRole


class TraceRow(Model):
    __tablename__ = "memory_traces"
    __table_args__ = (Index("ix_memory_traces_status_activity", "status", "last_active_at"),)
    trace_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    scope_id: Mapped[str] = mapped_column(ForeignKey("memory_scopes.scope_id"), nullable=False)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    stream_key: Mapped[str] = mapped_column(String(128), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    revision: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    last_active_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    origin: Mapped[dict | None] = mapped_column(JSON)
    previous_trace_id: Mapped[str | None] = mapped_column(String(36))
    end_reason: Mapped[str | None] = mapped_column(String(255))


class StreamRow(Model):
    __tablename__ = "memory_streams"
    __table_args__ = (UniqueConstraint("scope_id", "generation", "stream_key"),)
    stream_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    scope_id: Mapped[str] = mapped_column(ForeignKey("memory_scopes.scope_id"), nullable=False)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    stream_key: Mapped[str] = mapped_column(String(128), nullable=False)
    open_trace_id: Mapped[str | None] = mapped_column(ForeignKey("memory_traces.trace_id"))
    revision: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)


class TurnRow(Model):
    __tablename__ = "memory_turns"
    __table_args__ = (
        UniqueConstraint("trace_id", "sequence"),
        UniqueConstraint("scope_id", "generation", "stream_key", "source_event_id"),
    )
    turn_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    trace_id: Mapped[str] = mapped_column(ForeignKey("memory_traces.trace_id"), nullable=False)
    sequence: Mapped[int] = mapped_column(BigInteger, nullable=False)
    source_event_id: Mapped[str] = mapped_column(String(255), nullable=False)
    scope_id: Mapped[str] = mapped_column(ForeignKey("memory_scopes.scope_id"), nullable=False)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    stream_key: Mapped[str] = mapped_column(String(128), nullable=False)
    source_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    actor_id: Mapped[str] = mapped_column(String(255), nullable=False)
    run_id: Mapped[str | None] = mapped_column(String(255))
    role: Mapped[TurnRole] = mapped_column(String(32), nullable=False)
    audience: Mapped[list | None] = mapped_column(JSON)
    content: Mapped[list] = mapped_column(JSON, nullable=False)
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    purged_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    metadata_json: Mapped[dict] = mapped_column("metadata", JSON, nullable=False)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
