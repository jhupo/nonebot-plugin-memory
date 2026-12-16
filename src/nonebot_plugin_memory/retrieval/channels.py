"""Parallel backend calls and read pointers for host-maintained indexes."""

import asyncio
import math
from dataclasses import replace

from sqlalchemy import select, tuple_

from ..config import BackendConfig
from ..exceptions import RetrievalUnavailableError
from ..indexing.changes import partition
from ..scope import MemoryScope
from ..storage.models import IndexStateRow, ScopeRow
from . import RetrievalMatch
from .lexical import LexicalBackend

_DEFAULT = BackendConfig()


def check_backends(memory):
    from ..exceptions import ConfigurationError

    if memory._embeddings is not None and not callable(getattr(memory._embeddings, "embed", None)):
        raise ConfigurationError("EmbeddingProvider.embed is required")
    for name, options in memory.config.memory_retrieval_backends.items():
        backend = memory._backends.get(name)
        if not options.enabled and backend:
            raise ConfigurationError(f"disabled backend registered: {name}")
        if options.required and name == "semantic" and backend is None:
            raise ConfigurationError("semantic backend is required")
        provider = backend or LexicalBackend(memory, name)
        for field in ("analyzer", "dimensions", "model_id"):
            expected = getattr(options, field)
            component = memory._writers.get(name, provider) if field == "model_id" else provider
            if expected is not None and getattr(component, field, None) != expected:
                raise ConfigurationError(f"{name} backend {field} mismatch")


async def pointers(session, memory, scopes):
    if not scopes or not memory._writers:
        return {}
    rows = await session.execute(
        select(ScopeRow, IndexStateRow)
        .join(IndexStateRow, IndexStateRow.scope_id == ScopeRow.scope_id)
        .where(
            ScopeRow.deployment == memory.config.memory_namespace,
            tuple_(ScopeRow.namespace, ScopeRow.key).in_([(s.namespace, s.key) for s in scopes]),
            IndexStateRow.backend.in_(tuple(memory._writers)),
            IndexStateRow.status == "active",
        )
    )
    return {
        (state.backend, scope.namespace, scope.key): (
            partition(scope, state),
            state.applied_revision,
        )
        for scope, state in rows
        if state.model_id == memory._writers[state.backend].model_id
    }


async def _recall(memory, name, options, query, scopes, snapshot, indexes):
    provider = memory._backends.get(name)
    if not options.enabled or (provider is None and name == "semantic"):
        raise RetrievalUnavailableError(f"channel unavailable: {name}")
    provider = provider or LexicalBackend(memory, name)
    limit = min(memory.config.memory_search_max_top_k, options.candidates, query.top_k * 2)
    backend_query = replace(query, mode=name)
    kwargs = {}
    lag = False
    mark = None
    if name in memory._writers:
        active = [indexes.get((name, *key)) for key in snapshot]
        partitions = tuple(item[0] for item in active if item)
        lag = any(item is None or item[1] < value[1] for item, value in zip(active, snapshot.values(), strict=True))
        mark = min((item[1] if item else 0 for item in active), default=0)
        kwargs["partitions"] = partitions
    elif name not in memory._backends:
        mark = min((rev for _, rev in snapshot.values()), default=0)
    if name == "semantic" and memory._embeddings is not None and query.text:
        (vector,) = await memory._embeddings.embed((query.text,))
        dim = options.dimensions or getattr(provider, "dimensions", None)
        if not vector or (dim and len(vector) != dim) or not all(math.isfinite(n) for n in vector):
            raise ValueError("invalid query embedding")
        kwargs["query_vector"] = tuple(vector)
    matches: tuple[RetrievalMatch, ...] = ()
    if scopes and kwargs.get("partitions", True):
        matches = await provider.search(backend_query, scopes=scopes, top_k=limit, **kwargs)
    if len(matches) > limit or any(
        not isinstance(m, RetrievalMatch)
        or m.scope not in scopes
        or type(m.revision) is not int
        or not math.isfinite(m.score)
        or not m.entry_id
        or not m.reason
        for m in matches
    ):
        raise ValueError("invalid retrieval response")
    if lag:
        fallback = await LexicalBackend(memory, "fulltext" if name == "fulltext" else "keyword").search(
            backend_query, scopes=scopes, top_k=limit
        )
        matches = (*fallback, *matches)
    return matches, mark, lag


async def recall(memory, query, scopes, snapshot, indexes):
    options = memory.config.memory_retrieval_backends
    if query.mode == "hybrid":
        names = ["keyword"]
        if "fulltext" in memory._backends or ("fulltext" in options and options["fulltext"].enabled):
            names.append("fulltext")
        if "semantic" not in options or options["semantic"].enabled:
            names.append("semantic")
    else:
        names = [query.mode]

    async def run(name):
        config = options.get(name, _DEFAULT)
        async with asyncio.timeout(config.timeout_seconds):
            return await _recall(memory, name, config, query, scopes, snapshot, indexes)

    values = await asyncio.gather(*(run(name) for name in names), return_exceptions=True)
    used, degraded, marks = [], [], {}
    scores: dict[tuple[str, int, MemoryScope], float] = {}
    reasons: dict[tuple[str, int, MemoryScope], list[tuple[str, str]]] = {}
    for name, result in zip(names, values, strict=True):
        config = options.get(name, _DEFAULT)
        if isinstance(result, BaseException):
            if not isinstance(result, Exception):
                raise result
            if query.mode != "hybrid" or config.required:
                raise RetrievalUnavailableError(f"retrieval backend failed: {name}") from result
            degraded.append(name)
            continue
        matches, mark, lag = result
        used.append(name)
        if mark is not None:
            marks[name] = mark
        if lag:
            degraded.append(name)
        seen = set()
        for match in matches:
            key = (match.entry_id, match.revision, match.scope)
            reasons.setdefault(key, []).append((name, match.reason))
            if key not in seen:
                seen.add(key)
                scores[key] = scores.get(key, 0.0) + config.weight / (memory.config.memory_rrf_k + len(seen))
    if not used:
        raise RetrievalUnavailableError("all retrieval backends failed")
    return used, degraded, marks, scores, reasons
