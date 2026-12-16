"""Host-provided scope and authorization inputs."""

from __future__ import annotations

from abc import abstractmethod
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from ._utils import keyed_digest, utc_now
from .exceptions import AccessDeniedError


@dataclass(frozen=True, slots=True)
class MemoryScope:
    namespace: str
    key: str

    def __post_init__(self) -> None:
        if not self.namespace or not self.key:
            raise ValueError("scope namespace and key must be nonempty")


@dataclass(frozen=True, slots=True)
class MemoryAccess:
    principal_id: str
    conversation_key: str
    audience: tuple[str, ...]
    readable_scopes: tuple[MemoryScope, ...]
    writable_scopes: tuple[MemoryScope, ...]
    actions: frozenset[str]
    policy_version: str
    grant_id: str
    expires_at: datetime
    correlation_id: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "audience", tuple(self.audience))
        object.__setattr__(self, "readable_scopes", tuple(self.readable_scopes))
        object.__setattr__(self, "writable_scopes", tuple(self.writable_scopes))
        object.__setattr__(self, "actions", frozenset(self.actions))
        if not all(
            (
                self.principal_id,
                self.conversation_key,
                self.policy_version,
                self.grant_id,
                self.correlation_id,
            )
        ):
            raise ValueError("access identifiers must be nonempty")
        if self.expires_at.tzinfo is None or self.expires_at.utcoffset() is None:
            raise ValueError("expires_at must be timezone-aware")
        if not self.audience or any(not value for value in self.audience):
            raise ValueError("audience must contain nonempty identifiers")
        if len(set(self.readable_scopes)) != len(self.readable_scopes):
            raise ValueError("readable scopes must be unique")
        if len(set(self.writable_scopes)) != len(self.writable_scopes):
            raise ValueError("writable scopes must be unique")

    def _stream_key(self, key: bytes) -> str:
        return keyed_digest(key, [self.conversation_key, list(self.audience)])

    async def _check(
        self,
        policy: AccessPolicy,
        action: str,
        *scopes: MemoryScope,
        write: bool = False,
    ) -> None:
        """A call is one phase. Never carry authorization across external I/O."""
        if action not in self.actions:
            raise AccessDeniedError("action not permitted")
        allowed = self.writable_scopes if write else self.readable_scopes
        if not set(scopes).issubset(allowed):
            raise AccessDeniedError("scope not permitted")
        if utc_now() >= self.expires_at:
            raise AccessDeniedError("authorization expired")
        for scope in dict.fromkeys(scopes) or (None,):
            try:
                await policy.check(self, action=action, scope=scope)
            except AccessDeniedError:
                raise
            except Exception as exc:
                raise AccessDeniedError("authorization policy failed") from exc
            if utc_now() >= self.expires_at:
                raise AccessDeniedError("authorization expired")


class AccessPolicy(Protocol):
    @abstractmethod
    async def check(self, access: MemoryAccess, *, action: str, scope: MemoryScope | None) -> None: ...


class BackgroundPolicy(AccessPolicy, Protocol):
    """Resolve a stored, opaque grant against the host's current authority."""

    @abstractmethod
    async def resolve(self, *, grant_id: str, policy_version: str) -> MemoryAccess: ...
