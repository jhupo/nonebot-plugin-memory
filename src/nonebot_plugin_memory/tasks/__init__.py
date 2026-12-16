"""Transactional job leasing helpers.

Callers own the transaction and must commit it before running a job. Every
completion or renewal is conditional on the lease token and deadline.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta

from sqlalchemy import ColumnElement, case, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from .._utils import db_utc, keyed_digest, new_id, utc_now
from ..exceptions import AccessDeniedError
from ..scope import MemoryAccess, MemoryScope
from ..storage.models import JobRow

# Every producer uses the same priority and worker eligibility rules.
PRIORITY = {
    "erasure": 100,
    "expire": 100,
    "extension_erase": 100,
    "index_erase": 100,
    "index": 70,
    "index_build": 70,
    "index_retire": 70,
    "event": 50,
    "extract": 10,
    "consolidate": 10,
    "skill_extract": 10,
    "skill_consolidate": 10,
    "extension_task": 10,
}


async def db_time(session) -> datetime:
    bind = session.get_bind(mapper=JobRow)
    if bind.dialect.name == "sqlite":
        value = await session.scalar(
            select(func.strftime("%Y-%m-%d %H:%M:%f", "now")),
            bind_arguments={"mapper": JobRow},
        )
        return db_utc(datetime.fromisoformat(value))
    value = await session.scalar(select(func.clock_timestamp()), bind_arguments={"mapper": JobRow})
    return db_utc(value)


def job_query(memory, kind: str, key: str, *, domain: str = "memory"):
    return select(JobRow).filter_by(
        deployment=memory.config.memory_namespace,
        domain=domain,
        kind=kind,
        dedupe_key=key,
    )


def enqueue(
    session,
    memory,
    kind,
    key,
    source,
    *,
    policy,
    domain="memory",
    run_at=None,
    prompt=None,
):
    """Enqueue inside the caller's transaction; no worker or I/O is started here."""
    job_id = new_id()
    session.add(
        JobRow(
            job_id=job_id,
            deployment=memory.config.memory_namespace,
            domain=domain,
            kind=kind,
            dedupe_key=key,
            source=source,
            policy_version=policy,
            prompt_version=prompt,
            priority=PRIORITY[kind],
            run_at=run_at or utc_now(),
            state="pending",
        )
    )
    return job_id


@dataclass(frozen=True, slots=True)
class JobLease:
    job_id: str
    owner: str
    token: int
    lease_until: datetime
    domain: str
    kind: str
    source: dict
    policy_version: str
    prompt_version: str | None
    attempts: int

    async def authorize(
        self,
        memory,
        action: str,
        scope: MemoryScope,
        *,
        write: bool = False,
        stream: str | None = None,
    ) -> MemoryAccess:
        """Resolve the host grant again before each privileged phase."""
        source = self.source
        resolve = getattr(memory._require_ready(), "resolve", None)
        if not callable(resolve):
            raise AccessDeniedError("background policy required")
        access = await resolve(grant_id=source["grant_id"], policy_version=self.policy_version)
        if (
            not isinstance(access, MemoryAccess)
            or access.grant_id != source["grant_id"]
            or access.policy_version != self.policy_version
            or keyed_digest(memory._key, [access.principal_id]) != source["principal_digest"]
        ):
            raise AccessDeniedError("background grant changed")
        if stream is not None and (scope not in access.readable_scopes or stream != access._stream_key(memory._key)):
            raise AccessDeniedError("background trace grant changed")
        if "extension" in source and source.get("audience_digest") != access._stream_key(memory._key):
            raise AccessDeniedError("extension audience changed")
        await memory._authorize(access, action, scope, write=write)
        return access

    def active(self, now: datetime):
        return (
            (JobRow.job_id == self.job_id)
            & (JobRow.state == "running")
            & (JobRow.lease_owner == self.owner)
            & (JobRow.lease_token == self.token)
            & (JobRow.lease_until > now)
        )


def _validate_time(now: datetime) -> None:
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")


async def claim(
    session: AsyncSession,
    *,
    owner: str,
    now: datetime,
    duration: timedelta,
    deployment: str | None = None,
    permitted=None,
    priorities: tuple[int, ...] = (),
) -> JobLease | None:
    """Claim one due job with a compare-and-swap update."""
    _validate_time(now)
    if not owner or duration <= timedelta(0):
        raise ValueError("owner and positive lease duration are required")
    eligible = or_(
        JobRow.state.in_(("pending", "retry_wait")),
        (JobRow.state == "running") & (JobRow.lease_until <= now),
    )
    statement = select(JobRow.job_id, JobRow.lease_token).where(
        eligible,
        JobRow.run_at <= now,
        permitted if permitted is not None else JobRow.domain == "memory",
    )
    if deployment is not None:
        statement = statement.where(JobRow.deployment == deployment)
    order: ColumnElement[int]
    if priorities:
        statement = statement.where(JobRow.priority.in_(priorities))
        order = case({v: i for i, v in enumerate(priorities)}, value=JobRow.priority)
    else:
        order = JobRow.priority.desc()
    statement = statement.order_by(order, JobRow.run_at, JobRow.job_id).limit(1)
    row = (await session.execute(statement)).first()
    if row is None:
        return None
    deadline = now + duration
    claimed = await session.execute(
        update(JobRow)
        .where(
            JobRow.job_id == row.job_id,
            JobRow.lease_token == row.lease_token,
            eligible,
            JobRow.run_at <= now,
        )
        .values(
            state="running",
            lease_owner=owner,
            lease_until=deadline,
            lease_token=JobRow.lease_token + 1,
            attempts=JobRow.attempts + 1,
        )
        .returning(
            JobRow.domain,
            JobRow.kind,
            JobRow.source,
            JobRow.policy_version,
            JobRow.prompt_version,
            JobRow.attempts,
        )
    )
    data = claimed.one_or_none()
    if data is None:
        return None
    return JobLease(
        row.job_id,
        owner,
        row.lease_token + 1,
        deadline,
        data.domain,
        data.kind,
        data.source,
        data.policy_version,
        data.prompt_version,
        data.attempts,
    )


async def release(session, lease, now, state, **values):
    _validate_time(now)
    stmt = update(JobRow).where(lease.active(now)).values(state=state, lease_owner=None, lease_until=None, **values)
    return await session.scalar(stmt.returning(JobRow.job_id)) is not None


async def finish(session: AsyncSession, lease: JobLease, *, now: datetime, result: dict | None = None) -> bool:
    return await release(session, lease, now, "succeeded", result=result, error_kind=None)


async def renew(session: AsyncSession, lease: JobLease, *, now: datetime, duration: timedelta) -> JobLease | None:
    _validate_time(now)
    if duration <= timedelta(0):
        raise ValueError("positive lease duration is required")
    deadline = now + duration
    updated = await session.scalar(
        update(JobRow).where(lease.active(now)).values(lease_until=deadline).returning(JobRow.job_id)
    )
    if updated is None:
        return None
    return replace(lease, lease_until=deadline)


async def retry(
    session: AsyncSession,
    lease: JobLease,
    *,
    now: datetime,
    run_at: datetime,
    error_kind: str,
    max_attempts: int,
) -> bool:
    """Release a live lease for retry, or mark the job failed at its limit."""
    _validate_time(now)
    _validate_time(run_at)
    if run_at < now or not error_kind or max_attempts <= 0:
        raise ValueError("invalid retry parameters")
    state = case((JobRow.attempts >= max_attempts, "failed"), else_="retry_wait")
    return await release(session, lease, now, state, run_at=run_at, error_kind=error_kind)
