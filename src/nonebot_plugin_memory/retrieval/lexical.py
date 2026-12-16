"""Bounded Unicode keyword and lexical recall, also used while an index catches up."""

import re
from collections import defaultdict
from unicodedata import normalize

import nonebot_plugin_orm as orm
from sqlalchemy import select

from .._utils import db_utc
from ..scope import MemoryScope
from ..storage.models import EntryRow, ScopeRow
from . import RetrievalBackend, RetrievalMatch
from .visibility import filtered, unshadowed, visible


def fold(value: str) -> str:
    return normalize("NFKC", value).casefold()


def _terms(text):
    for word in re.findall(r"[\u3400-\u9fff]+|[^\W\u3400-\u9fff]+", text):
        if len(word) > 1 and "\u3400" <= word[0] <= "\u9fff":
            yield from (word[i : i + 2] for i in range(len(word) - 1))
        else:
            yield word


class LexicalBackend(RetrievalBackend):
    analyzer = "nfkc-casefold-cjk2-v1"
    modes = frozenset({"keyword", "fulltext"})

    def __init__(self, memory, mode):
        self.deployment = memory.config.memory_namespace
        self.mode = mode
        self.aliases = memory.config.memory_key_aliases
        self.strategy = memory.config.memory_lexical_index
        self.counters = memory._counters

    async def search(self, query, *, scopes, top_k, partitions=None, query_vector=None):
        if partitions is not None or query_vector is not None:
            raise ValueError("lexical recall reads the database, not external partitions or vectors")
        needle = fold(query.text or "").strip()
        terms = set(_terms(needle)) if self.mode == "fulltext" else set()
        names_by_key = defaultdict(list)
        for alias, key in self.aliases.items():
            names_by_key[key].append(alias)
        best = []
        async with orm.get_session() as session:
            strategy = "scan"
            if (
                self.strategy != "scan"
                and self.mode == "keyword"
                and len(names_by_key) <= 512
                and "\x00" not in needle
                and len(needle) >= 3
            ):
                from .projection import available, candidates

                if await available(session):
                    strategy = self.strategy
            self.counters[f"lexical.{strategy}"] += 1
            scanned = 0
            priority = {scope: i for i, scope in enumerate(scopes)}
            stmt = (
                select(
                    EntryRow.entry_id,
                    EntryRow.revision,
                    EntryRow.memory_key,
                    EntryRow.topic,
                    EntryRow.content,
                    EntryRow.observed_at,
                    ScopeRow.namespace,
                    ScopeRow.key,
                )
                .select_from(EntryRow)
                .join(ScopeRow, EntryRow.scope_id == ScopeRow.scope_id)
                .where(*visible(self.deployment, scopes))
            )
            if len(scopes) > 1:
                stmt = stmt.where(unshadowed(self.deployment, scopes, ranked=True))
            stmt = filtered(stmt, query)
            if strategy != "scan":
                predicate = candidates(needle, names_by_key)
                stmt = (
                    stmt.add_columns(predicate.label("would_match")) if strategy == "shadow" else stmt.where(predicate)
                )
            stream = await session.stream(stmt.execution_options(yield_per=128))
            async for row in stream:
                scanned += 1
                names = [row.memory_key, *names_by_key.get(row.memory_key, ())]
                title = fold(" ".join([row.topic, *names]))
                body = fold(row.content)
                exact = query.memory_key == row.memory_key or needle in map(fold, names)
                score = 2 * title.count(needle) + body.count(needle) if needle else 1
                if terms:
                    score = 5 * score + sum(2 * title.count(t) + body.count(t) for t in terms)
                if not score:
                    continue
                if strategy == "shadow" and not row.would_match:
                    self.counters["lexical.shadow_misses"] += 1
                scope = MemoryScope(row.namespace, row.key)
                match = RetrievalMatch(
                    row.entry_id,
                    row.revision,
                    scope,
                    float(score),
                    "exact_key" if exact else self.mode,
                )
                best.append(
                    (
                        not exact,
                        -score,
                        priority[scope],
                        -db_utc(row.observed_at).timestamp(),
                        row.entry_id,
                        match,
                    )
                )
                if len(best) >= top_k * 2:
                    best.sort()
                    del best[top_k:]
        self.counters["lexical.scored"] += scanned
        return tuple(item[-1] for item in sorted(best)[:top_k])
