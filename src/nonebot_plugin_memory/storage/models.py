"""Only durable domain state. No queue or SDK objects."""

from datetime import UTC, datetime
from uuid import uuid4

from nonebot_plugin_orm import Model
from sqlalchemy import JSON, DateTime, Index, SmallInteger, UniqueConstraint
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.orm import Mapped, mapped_column

from ..types import MemoryEntry


def now() -> datetime:
    return datetime.now(UTC)


def uid() -> str:
    return str(uuid4())


class Space(Model):
    __tablename__ = "memory_spaces"
    scope: Mapped[str] = mapped_column(primary_key=True)
    revision: Mapped[int] = mapped_column(default=0)
    generation: Mapped[int] = mapped_column(default=0)


class Item(Model):
    __tablename__ = "memory_items"
    __table_args__ = (
        UniqueConstraint("scope", "key"),
        Index("ix_item_recent", "scope", "updated_at"),
        Index("ix_item_grams", "grams", postgresql_using="gin"),
    )
    id: Mapped[str] = mapped_column(primary_key=True, default=uid)
    scope: Mapped[str]
    key: Mapped[str | None]
    content: Mapped[str]
    revision: Mapped[int] = mapped_column(default=1)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    evidence: Mapped[list] = mapped_column(JSON, default=list)
    grams: Mapped[list | None] = mapped_column(JSON().with_variant(ARRAY(SmallInteger), "postgresql"), deferred=True)
    vector: Mapped[list | None] = mapped_column(JSON(none_as_null=True), deferred=True)
    model: Mapped[str | None]

    def entry(self) -> MemoryEntry:
        return MemoryEntry(
            self.id,
            self.content,
            self.key,
            self.updated_at.replace(tzinfo=UTC) if self.updated_at.tzinfo is None else self.updated_at.astimezone(UTC),
        )


class Dialog(Model):
    __tablename__ = "memory_dialogs"
    scope: Mapped[str] = mapped_column(primary_key=True)
    conversation: Mapped[str] = mapped_column(primary_key=True)
    claim: Mapped[str | None]
    available: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)
    failures: Mapped[int] = mapped_column(default=0)


class Turn(Model):
    __tablename__ = "memory_messages"
    __table_args__ = (
        UniqueConstraint("scope", "conversation", "turn_id"),
        Index("ix_pending_messages", "processed", "scope", "conversation", "created_at"),
    )
    id: Mapped[str] = mapped_column(primary_key=True, default=uid)
    scope: Mapped[str]
    conversation: Mapped[str]
    turn_id: Mapped[str]
    user: Mapped[str]
    assistant: Mapped[str]
    instructions: Mapped[str | None]
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    processed: Mapped[bool] = mapped_column(default=False)


class Suggestion(Model):
    __tablename__ = "memory_suggestions"
    id: Mapped[str] = mapped_column(primary_key=True, default=uid)
    scope: Mapped[str] = mapped_column(index=True)
    content: Mapped[str]
    target: Mapped[str | None]
    revision: Mapped[int | None]
    evidence: Mapped[list] = mapped_column(JSON)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
