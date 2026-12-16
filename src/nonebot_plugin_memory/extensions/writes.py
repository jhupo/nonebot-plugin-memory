"""Extension-only inserts, committed under the same lease as the task result."""

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime

from sqlalchemy import Table

from .._utils import as_utc, utc_now
from ..exceptions import AccessDeniedError, ConfigurationError, RevisionConflictError

WriteCallback = Callable[[], Iterable[tuple[Table, Mapping[str, object]]]]


def validate_tables(extension):
    tables = getattr(extension, "tables", ())
    if not isinstance(tables, (tuple, list, frozenset)):
        raise ConfigurationError("extension tables must be a sequence")
    if tables and not callable(getattr(extension, "erase", None)):
        raise ConfigurationError("persisting extensions require an erase hook")
    for table in tables:
        if (
            not isinstance(table, Table)
            or table.name.casefold().startswith("memory_")
            or not {"scope_id", "generation", "expires_at"} <= set(table.c.keys())
        ):
            raise ConfigurationError("invalid extension table or scope columns")
    return tuple(tables)


@dataclass(slots=True)
class TaskWrites:
    scope_id: str
    generation: int
    revision: int
    deadline: datetime | None
    callbacks: list[WriteCallback] = field(default_factory=list)

    async def apply(self, session, tables, scope):
        if not self.callbacks:
            return
        if scope.scope_id != self.scope_id or scope.generation != self.generation or scope.revision != self.revision:
            raise RevisionConflictError("extension task inputs changed")
        if self.deadline is not None and self.deadline <= utc_now():
            raise RevisionConflictError("extension task sources expired")
        for callback in self.callbacks:
            for table, values in callback():
                if not any(table is allowed for allowed in tables):
                    raise AccessDeniedError("undeclared extension table")
                row = dict(values)
                if (
                    row.get("scope_id", self.scope_id) != self.scope_id
                    or row.get("generation", self.generation) != self.generation
                ):
                    raise AccessDeniedError("extension write is outside the task scope")
                expiry = row.get("expires_at", self.deadline)
                if expiry is not None and not isinstance(expiry, datetime):
                    raise ValueError("expires_at must be a datetime")
                expiry = as_utc(expiry)
                if self.deadline and (not expiry or expiry > self.deadline):
                    raise AccessDeniedError("extension write exceeds the retention limit")
                if expiry and expiry <= utc_now():
                    raise RevisionConflictError("extension write expired")
                row.update(
                    scope_id=self.scope_id,
                    generation=self.generation,
                    expires_at=expiry,
                )
                await session.execute(table.insert(), row)
