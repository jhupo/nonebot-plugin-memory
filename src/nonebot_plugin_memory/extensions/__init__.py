"""Contracts, declarations and lifecycle of optional Memory extensions."""

from __future__ import annotations

from abc import abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from inspect import iscoroutinefunction
from typing import TYPE_CHECKING, Protocol

from ..exceptions import ConfigurationError
from ..scope import MemoryAccess, MemoryScope
from ..types import ContextFragment
from .context import ExtensionContext

if TYPE_CHECKING:
    from ..memory import Memory

EVENT_TYPES = frozenset(
    {
        "trace.sealed",
        "observation.created",
        "entry.changed",
        "entry.expired",
        "entry.forgotten",
        "scope.cleared",
    }
)


@dataclass(frozen=True, slots=True)
class MemoryEvent:
    """Committed, body-free change delivered to a registered extension."""

    event_id: str
    event_type: str
    schema_version: int
    scope: MemoryScope
    generation: int
    revision: int
    object_type: str
    object_id: str
    source: str
    correlation_id: str
    occurred_at: datetime


class EventHandler(Protocol):
    """Structural documentation for an extension event handler."""

    name: str
    event_types: frozenset[str]
    handler_version: str

    @abstractmethod
    async def on_event(self, event: MemoryEvent, *, access: MemoryAccess) -> None:
        """Handle one event idempotently; retries may repeat the same event."""
        ...


class MemoryExtension:
    """Optional base for domain extensions. Only declare the capabilities you own.

    No default erase hook: a persistent extension must implement real cleanup.
    Independent implementations can still register by structure.
    """

    name: str
    handler_version = "1"
    event_types: frozenset[str] = frozenset()
    task_types: frozenset[str] = frozenset()

    def validate_turn_metadata(self, metadata: Mapping[str, object]) -> None:
        """Validate only this extension’s immutable metadata partition before storage."""

    async def start(self, context: ExtensionContext) -> None:
        """Acquire resources in registration order, if needed."""

    async def stop(self, context: ExtensionContext) -> None:
        """Release resources in reverse registration order, if needed."""


class ExtensionTaskHandler(Protocol):
    """Finite task surface used with ExtensionContext.enqueue."""

    name: str
    task_types: frozenset[str]

    @abstractmethod
    async def run_task(
        self,
        task_type: str,
        payload: dict,
        *,
        job_id: str,
        access: MemoryAccess,
        context: ExtensionContext,
    ) -> None:
        """Run idempotently by job_id; retries may repeat this call."""
        ...


class ContextContributor(Protocol):
    name: str

    @abstractmethod
    async def contribute(self, access: MemoryAccess, *, run: object) -> tuple[ContextFragment, ...]: ...


@dataclass(frozen=True, slots=True)
class ExtensionSpec:
    """Registration-time declarations, independent of mutable handler state."""

    event_types: frozenset[str]
    task_types: frozenset[str]
    handler_version: str
    tables: tuple
    erase: bool


def describe_extension(extension) -> ExtensionSpec:
    from .writes import validate_tables

    def names(field):
        values = getattr(extension, field, ())
        if not isinstance(values, (list, tuple, set, frozenset)) or not all(isinstance(v, str) for v in values):
            raise ConfigurationError(f"invalid extension {field}")
        return tuple(values)

    event_types = names("event_types")
    task_types = names("task_types")
    if not EVENT_TYPES.issuperset(event_types):
        raise ConfigurationError("extension declares unsupported event types")
    if len(set(task_types)) != len(task_types) or any(not v or len(v) > 128 for v in task_types):
        raise ConfigurationError("invalid extension task types")
    for subscriptions, hook in ((event_types, "on_event"), (task_types, "run_task")):
        if subscriptions and not callable(getattr(extension, hook, None)):
            raise ConfigurationError(f"extension requires {hook}")
    handler_version = getattr(extension, "handler_version", "1")
    if not isinstance(handler_version, str) or not handler_version:
        raise ConfigurationError("extension handler_version must be nonempty")
    for hook in ("start", "stop", "erase", "validate_turn_metadata", "contribute"):
        value = getattr(extension, hook, None)
        if value is not None and not callable(value):
            raise ConfigurationError(f"extension {hook} hook must be callable")
    if iscoroutinefunction(getattr(extension, "validate_turn_metadata", None)):
        raise ConfigurationError("validate_turn_metadata must be synchronous")
    return ExtensionSpec(
        frozenset(event_types),
        frozenset(task_types),
        handler_version,
        validate_tables(extension),
        callable(getattr(extension, "erase", None)),
    )


class Extensions:
    """Keep declarations and successfully started instances local to one Memory."""

    def __init__(self, memory: Memory) -> None:
        self._memory = memory
        self.instances: dict[str, object] = {}
        self.specs: dict[str, ExtensionSpec] = {}
        self._started: list[str] = []

    def add(self, name: str, extension: object) -> None:
        self.specs[name] = describe_extension(extension)
        self.instances[name] = extension

    def validate(self) -> None:
        memory = self._memory
        if memory.config.memory_skill_enabled and "skill" not in self.instances:
            raise ConfigurationError("construct SkillMemory before starting the enabled extension")
        if memory.config.memory_skill_delivery_enabled:
            skill = self.instances.get("skill")
            if not memory.config.memory_skill_enabled or not getattr(skill, "_delivery", None):
                raise ConfigurationError("Skill delivery requires enabled Skill memory and a delivery adapter")
        if not memory._frozen:
            # Freeze declarations once startup succeeds.
            self.specs = {name: describe_extension(extension) for name, extension in self.instances.items()}
        has_event_handlers = any(spec.event_types or spec.task_types for spec in self.specs.values())
        if has_event_handlers and not callable(getattr(memory._policy, "resolve", None)):
            raise ConfigurationError("BackgroundPolicy.resolve is required for extension events")
        if memory.config.memory_extensions.keys() - self.specs.keys():
            raise ConfigurationError("configuration names an unregistered extension")

    async def start(self) -> None:
        for name in self.instances:
            start = getattr(self.instances[name], "start", None)
            if callable(start):
                await start(ExtensionContext(name, self._memory))
            self._started.append(name)

    async def stop(self) -> list[Exception]:
        errors = []
        while self._started:
            name = self._started.pop()
            stop = getattr(self.instances[name], "stop", None)
            if callable(stop):
                try:
                    await stop(ExtensionContext(name, self._memory))
                except Exception as error:
                    errors.append(error)
        return errors
