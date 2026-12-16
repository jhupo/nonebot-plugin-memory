"""Request diagnostics and deployment-level counters. No content or identity labels."""

from collections.abc import Awaitable, Callable
from functools import wraps
from time import perf_counter
from typing import TYPE_CHECKING, ParamSpec, TypeVar, cast

import nonebot_plugin_orm as orm
from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError

from ._utils import db_utc, utc_now
from .exceptions import MemoryPluginError, StorageError
from .providers import ModelClient, ModelResult
from .storage.models import ErasureRow, IndexStateRow, JobRow, ObservationRow, ScopeRow
from .types import MemoryContext, SearchResult

if TYPE_CHECKING:
    from .memory import Memory

P = ParamSpec("P")
T = TypeVar("T")


class MeasuredModel(ModelClient):
    """Count calls across both domains without keeping any model inputs or outputs."""

    def __init__(self, client: ModelClient, counters):
        self.client = client
        self.counters = counters

    async def generate_structured(self, *, purpose, system, user):
        if purpose not in {"extraction", "consolidation", "summary"}:
            raise ValueError("unsupported model purpose")
        prefix = f"model.{purpose}"
        started = perf_counter()
        try:
            value = await self.client.generate_structured(purpose=purpose, system=system, user=user)
            if isinstance(value, ModelResult):
                self.counters[prefix + ".input_tokens"] += value.input_tokens
                self.counters[prefix + ".output_tokens"] += value.output_tokens
                return value.output
            self.counters[prefix + ".usage_unavailable"] += 1
            return value
        except Exception:
            self.counters[prefix + ".errors"] += 1
            raise
        finally:
            self.counters[prefix + ".calls"] += 1
            self.counters[prefix + ".seconds"] += perf_counter() - started


def operation(function: Callable[P, Awaitable[T]]) -> Callable[P, Awaitable[T]]:
    """Attach request metadata at public boundaries, without retaining request objects."""
    name = function.__name__

    @wraps(function)
    async def measured(*args: P.args, **kwargs: P.kwargs) -> T:
        self = args[0] if args else kwargs["self"]
        access = args[1] if len(args) > 1 else kwargs.get("access")
        memory = cast("Memory", getattr(self, "_memory", self))
        counters = memory._counters
        request_id = kwargs.get("request_id")
        if not isinstance(request_id, str) or not request_id:
            request_id = getattr(access, "correlation_id", None)
        started = perf_counter()
        try:
            result = await function(*args, **kwargs)
            if isinstance(result, SearchResult):
                for backend in result.degraded_backends:
                    counters[f"degraded.{backend}"] += 1
            if isinstance(result, MemoryContext):
                for extension in result.degraded_extensions:
                    counters[f"degraded.extension.{extension}"] += 1
                counters["context.omissions"] += len(result.omissions)
            return result
        except MemoryPluginError as error:
            error.request_id = request_id
            counters[f"errors.{error.code}"] += 1
            raise
        except SQLAlchemyError as cause:
            failure = StorageError("memory database operation failed")
            failure.request_id = request_id
            counters["errors.storage"] += 1
            raise failure from cause
        finally:
            counters[f"calls.{name}"] += 1
            counters[f"seconds.{name}"] += perf_counter() - started

    return measured


async def snapshot(memory) -> dict[str, int | float]:
    """Trusted operator endpoint, not an agent tool. Database gauges plus process counters."""
    deployment = memory.config.memory_namespace
    now = utc_now()
    result = dict(memory._counters)
    scopes = select(ScopeRow.scope_id).where(ScopeRow.deployment == deployment)
    async with orm.get_session() as session:
        jobs = await session.execute(
            select(
                JobRow.domain,
                JobRow.kind,
                JobRow.state,
                func.count(),
                func.min(JobRow.run_at),
            )
            .where(
                JobRow.deployment == deployment,
                JobRow.state.in_(("pending", "retry_wait", "running", "failed")),
            )
            .group_by(JobRow.domain, JobRow.kind, JobRow.state)
        )
        for domain, kind, state, count, oldest in jobs:
            prefix = f"jobs.{domain}.{kind}.{state}"
            result[prefix] = count
            if state in {"pending", "retry_wait"}:
                result[prefix + ".oldest_seconds"] = max(0, (now - db_utc(oldest)).total_seconds())
        result["erasures.unconfirmed"] = await session.scalar(
            select(func.count())
            .select_from(ErasureRow)
            .where(ErasureRow.scope_id.in_(scopes), ErasureRow.state != "completed")
        )
        for status, count in await session.execute(
            select(ObservationRow.status, func.count())
            .where(ObservationRow.scope_id.in_(scopes))
            .group_by(ObservationRow.status)
        ):
            result[f"observations.{status}"] = count
        for backend, lag in await session.execute(
            select(
                IndexStateRow.backend,
                func.max(ScopeRow.revision - IndexStateRow.applied_revision),
            )
            .join(ScopeRow)
            .where(ScopeRow.deployment == deployment, IndexStateRow.status == "active")
            .group_by(IndexStateRow.backend)
        ):
            result[f"index.{backend}.max_lag"] = lag
    return result
