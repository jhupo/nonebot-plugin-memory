"""One immutable idempotency key for both lookup and commit."""

from datetime import timedelta

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from .._utils import db_utc, keyed_digest, new_id, utc_now
from ..exceptions import IdempotencyConflictError
from ..scope import MemoryAccess
from .models import IdempotencyRow


class WriteRequest:
    """Hash exactly once, using the same persisted key for lookup and save."""

    def __init__(
        self,
        memory,
        access: MemoryAccess,
        operation: str,
        request_id: str,
        *,
        target,
        body,
    ):
        self._key = dict(
            namespace=memory.config.memory_namespace,
            principal_id=access.principal_id,
            operation=operation,
            request_id=request_id,
            target_digest=keyed_digest(memory._key, target),
        )
        self._digest = keyed_digest(memory._key, body)
        self._ttl = timedelta(days=memory.config.memory_retention.idempotency_days)

    async def lookup(self, session: AsyncSession) -> dict | None:
        """Check input identity here; each domain still validates its own result revision."""
        row = await session.scalar(select(IdempotencyRow).filter_by(**self._key))
        if row is None:
            return None
        if db_utc(row.expires_at) <= utc_now():
            await session.delete(row)
            await session.flush()
            return None
        if row.request_digest != self._digest:
            raise IdempotencyConflictError("request ID reused with different input")
        return row.result

    def save(self, session: AsyncSession, result: dict) -> None:
        """Persist only replay data in the domain transaction; never commit here."""
        session.add(
            IdempotencyRow(
                id=new_id(),
                **self._key,
                request_digest=self._digest,
                result=result,
                expires_at=utc_now() + self._ttl,
            )
        )
