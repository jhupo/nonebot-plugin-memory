"""Restricted capabilities provided to a registered Memory extension."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import TYPE_CHECKING

import nonebot_plugin_orm as orm
from nonebot import logger
from sqlalchemy import select

from .._utils import db_utc, utc_now
from ..exceptions import (
    AccessDeniedError,
    ExtensionUnavailableError,
    RevisionConflictError,
)
from ..scope import MemoryAccess, MemoryScope
from ..storage.models import ScopeRow, TraceRow, TurnRow
from ..traces import Turn, TurnSegment
from .writes import TaskWrites, WriteCallback

if TYPE_CHECKING:
    from ..memory import Memory
    from ..providers import ModelClient


@dataclass(frozen=True, slots=True)
class ExtensionContext:
    """Extension-scoped capabilities; database sessions are never exposed."""

    name: str
    _memory: Memory = field(repr=False, compare=False)

    _writes: TaskWrites | None = field(default=None, repr=False, compare=False)

    @property
    def parameters(self) -> Mapping[str, object]:
        options = self._memory.config.memory_extensions.get(self.name)
        return MappingProxyType(options.model_copy(deep=True).parameters if options else {})

    def transaction(self, callback: WriteCallback) -> None:
        """Stage a synchronous producer of (declared table, values) pairs for task commit."""
        if self._writes is None or not callable(callback):
            raise ExtensionUnavailableError("transaction callbacks require an active task")
        self._writes.callbacks.append(callback)

    @property
    def model_client(self) -> ModelClient | None:
        return self._memory._model

    @property
    def logger(self):
        return logger

    async def read_trace(self, access: MemoryAccess, *, trace_id: str) -> tuple[Turn, ...]:
        """Read current sealed segments explicitly permitted to this extension."""
        if not trace_id:
            raise ValueError("trace ID is required")
        memory = self._memory
        if self.name not in memory._extensions.instances:
            raise ExtensionUnavailableError("extension is not registered")
        retention_days = memory.config.memory_retention.trace_days
        if retention_days is None:
            raise ExtensionUnavailableError("trace retention is not configured")
        memory._require_ready()
        sealed = (
            select(
                TraceRow.revision,
                ScopeRow.generation,
                ScopeRow.revision,
                ScopeRow.scope_id,
                ScopeRow.namespace,
                ScopeRow.key,
            )
            .join(ScopeRow, TraceRow.scope_id == ScopeRow.scope_id)
            .where(
                TraceRow.trace_id == trace_id,
                TraceRow.status == "sealed",
                TraceRow.generation == ScopeRow.generation,
                ScopeRow.deployment == memory.config.memory_namespace,
            )
        )
        async with orm.get_session() as session:
            header = (await session.execute(sealed)).first()
            if header is None:
                raise RevisionConflictError("trace is no longer available")
            target = MemoryScope(header.namespace, header.key)
            snapshot = tuple(header)
            scope_id, generation = header.scope_id, header.generation
        await memory._authorize(access, f"extension:{self.name}:read_trace", target)
        cutoff = utc_now() - timedelta(days=retention_days)
        async with orm.get_session() as session:
            current = (await session.execute(sealed)).first()
            if current is None or tuple(current) != snapshot:
                raise RevisionConflictError("trace changed during authorization")
            turns = (
                await session.scalars(
                    select(TurnRow)
                    .where(
                        TurnRow.trace_id == trace_id,
                        TurnRow.scope_id == scope_id,
                        TurnRow.generation == generation,
                        TurnRow.purged_at.is_(None),
                        TurnRow.observed_at > cutoff,
                        TurnRow.expires_at.is_(None) | (TurnRow.expires_at > utc_now()),
                    )
                    .order_by(TurnRow.sequence)
                )
            ).all()
        if any(row.audience is None or tuple(row.audience) != access.audience for row in turns):
            raise AccessDeniedError("trace audience is not authorized")
        result = []
        earliest = None
        for row in turns:
            visible = []
            for segment in row.content:
                if not isinstance(segment, dict):
                    continue
                allowed = segment.get("allowed_domains")
                kind = segment.get("kind")
                if not isinstance(allowed, list) or self.name not in allowed or not isinstance(kind, str):
                    continue
                visible.append(
                    TurnSegment(
                        kind=kind,
                        text=segment.get("text"),
                        reference_id=segment.get("reference_id"),
                        tool_call_id=segment.get("tool_call_id"),
                        allowed_domains=frozenset(allowed),
                        outcome=segment.get("outcome"),
                    )
                )
            if not visible:
                continue
            observed = db_utc(row.observed_at)
            expiry = observed + timedelta(days=retention_days)
            if row.expires_at:
                expiry = min(expiry, db_utc(row.expires_at))
            earliest = min(earliest or expiry, expiry)
            if self._writes:
                if self._writes.scope_id != scope_id or self._writes.generation != generation:
                    raise AccessDeniedError("trace is outside the extension task scope")
                self._writes.deadline = min(self._writes.deadline or expiry, expiry)
            partitions = row.metadata_json.get("extensions", {})
            metadata = partitions.get(self.name, {}) if isinstance(partitions, dict) else {}
            result.append(
                Turn(
                    turn_id=row.turn_id,
                    source_event_id=row.source_event_id,
                    role=row.role,
                    actor_id=row.actor_id,
                    audience=access.audience,
                    observed_at=observed,
                    segments=tuple(visible),
                    run_id=row.run_id,
                    metadata={"extensions": {self.name: metadata}} if metadata else {},
                )
            )
        await memory._authorize(access, f"extension:{self.name}:read_trace", target)
        async with orm.get_session() as session:
            current = (await session.execute(sealed)).first()
        if current is None or tuple(current) != snapshot:
            raise RevisionConflictError("trace changed during authorization")
        if earliest and earliest <= utc_now():
            raise RevisionConflictError("trace expired during authorization")
        return tuple(result)

    async def enqueue(
        self,
        access: MemoryAccess,
        *,
        task_type: str,
        target: MemoryScope,
        idempotency_key: str,
        payload: Mapping[str, object],
        run_at: datetime | None = None,
    ) -> str:
        from .jobs import submit

        return await submit(
            self._memory,
            self.name,
            access,
            task_type,
            target,
            idempotency_key,
            payload,
            run_at,
        )
