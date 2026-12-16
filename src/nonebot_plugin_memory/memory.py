"""Public memory API, host configuration and lifecycle."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime

from . import entries
from .config import MemoryConfig
from .context import Context
from .distillation.candidates import CandidateReview
from .distillation.candidates import page as candidate_page
from .entries import erasure, write
from .exceptions import ConfigurationError, MemoryNotReadyError
from .extensions import (
    ContextContributor,
    EventHandler,
    Extensions,
    ExtensionTaskHandler,
    MemoryExtension,
)
from .indexing import IndexWriter, rebuild
from .monitoring import MeasuredModel, operation
from .providers import ModelClient
from .retrieval import EmbeddingProvider, RetrievalBackend
from .retrieval.search import Search
from .runtime import MemoryRuntime
from .scope import AccessPolicy, MemoryAccess, MemoryScope
from .traces import TraceReceipt, Turn, TurnReceipt, journal
from .traces.recording import prepare_turn
from .types import (
    CATEGORIES,
    CandidatePage,
    CandidateReceipt,
    ErasureReceipt,
    ErasureStatus,
    MemoryEntry,
    MemoryQuery,
    SearchResult,
)


class Memory:
    """Host-owned policies, resources and authorized memory operations."""

    def __init__(self, *, config: MemoryConfig) -> None:
        self.config = config.model_copy(deep=True)
        self.context: Context = Context(self)
        self._policy: AccessPolicy | None = None
        self._model: ModelClient | None = None
        self._counters: defaultdict[str, int | float] = defaultdict(int)
        self._runtime = MemoryRuntime(self)
        self._writers: dict[str, IndexWriter] = {}
        self._embeddings: EmbeddingProvider | None = None
        self._backends: dict[str, RetrievalBackend] = {}
        self._extensions = Extensions(self)
        self._restore: tuple[str, str] | None = None
        self._ready = False
        self._frozen = False

    def _mutable(self) -> None:
        if self._frozen:
            raise ConfigurationError("components cannot be changed after startup")

    def use_restore_manifest(self, manifest: str, *, expected_digest: str) -> None:
        """Supply the external deletion ledger and its independently pinned digest."""
        self._mutable()
        if self._restore is not None or not manifest or not expected_digest:
            raise ConfigurationError("missing or duplicate restore manifest")
        self._restore = (manifest, expected_digest)

    def use_access_policy(self, policy: AccessPolicy) -> None:
        self._mutable()
        if self._policy is not None:
            raise ConfigurationError("access policy already configured")
        self._policy = policy

    def use_model(self, client: ModelClient) -> None:
        self._mutable()
        if self._model is not None:
            raise ConfigurationError("model already configured")
        if not callable(getattr(client, "generate_structured", None)):
            raise ConfigurationError("ModelClient.generate_structured is required")
        self._model = MeasuredModel(client, self._counters)

    def use_embeddings(self, provider: EmbeddingProvider) -> None:
        self._mutable()
        if self._embeddings is not None:
            raise ConfigurationError("embeddings already configured")
        self._embeddings = provider

    def use_retrieval_backend(self, name: str, backend: RetrievalBackend, *, writer: IndexWriter | None = None) -> None:
        self._mutable()
        if (
            name not in {"keyword", "semantic", "fulltext"}
            or name in self._backends
            or not callable(getattr(backend, "search", None))
            or name not in getattr(backend, "modes", ())
        ):
            raise ConfigurationError("invalid or duplicate retrieval backend")
        if writer is not None:
            model_id = getattr(writer, "model_id", None)
            if (
                not isinstance(model_id, str)
                or not model_id
                or len(model_id) > 255
                or not all(callable(getattr(writer, method, None)) for method in ("write", "erase", "verify", "retire"))
            ):
                raise ConfigurationError("invalid index writer")
            self._writers[name] = writer
        self._backends[name] = backend

    def register_extension(
        self,
        extension: MemoryExtension | ContextContributor | EventHandler | ExtensionTaskHandler,
    ) -> None:
        self._mutable()
        name = getattr(extension, "name", None)
        if (
            not isinstance(name, str)
            or not name
            or len(name) > 128
            or name in {"memory", "core"}
            or name in self._extensions.instances
        ):
            raise ConfigurationError("invalid, reserved, or duplicate extension name")
        if name == "skill":
            from .skills import SkillMemory

            if not isinstance(extension, SkillMemory) or extension._memory is not self:
                raise ConfigurationError("skill is reserved for the built-in extension")
        self._extensions.add(name, extension)

    async def start(self) -> None:
        if self._ready:
            raise ConfigurationError("memory is already started")
        if not callable(getattr(self._policy, "check", None)):
            raise ConfigurationError("access policy is required")
        if not self.config.memory_namespace:
            raise ConfigurationError("memory_namespace is required")
        if self.config.memory_digest_key is None or not self.config.memory_digest_key.get_secret_value():
            raise ConfigurationError("memory_digest_key is required")
        if self.config.memory_extraction_enabled and self._model is None:
            raise ConfigurationError("a model is required for extraction")
        if self.config.memory_extraction_enabled:
            if not callable(getattr(self._policy, "resolve", None)):
                raise ConfigurationError("BackgroundPolicy.resolve is required for extraction")
            if self.config.memory_retention.trace_days is None:
                raise ConfigurationError("memory_retention.trace_days is required for extraction")
        from .retrieval.channels import check_backends

        check_backends(self)
        self._extensions.validate()
        previously_frozen = self._frozen
        self._frozen = True
        try:
            if self.config.memory_restore_required and not self._restore:
                raise ConfigurationError("restore requires an independent erasure manifest")
            if self._restore:
                from .recovery import replay

                await replay(self, *self._restore)
            if self.config.memory_retention.entry_days:
                from .tasks.retention import cap_entries

                await cap_entries(self)
            await self._extensions.start()
            self._runtime.start()
        except BaseException:
            await self._extensions.stop()
            self._frozen = previously_frozen
            raise
        self._ready = True

    async def stop(self) -> None:
        self._ready = False
        await self._runtime.stop()
        errors = await self._extensions.stop()
        if errors:
            raise ExceptionGroup("extension shutdown failed", errors)

    def _require_ready(self) -> AccessPolicy:
        if not self._ready or self._policy is None:
            raise MemoryNotReadyError("memory is not ready")
        return self._policy

    async def _authorize(
        self,
        access: MemoryAccess,
        action: str,
        *scopes: MemoryScope,
        write: bool = False,
    ) -> None:
        await access._check(self._require_ready(), action, *scopes, write=write)

    @property
    def _key(self) -> bytes:
        assert self.config.memory_digest_key is not None
        return self.config.memory_digest_key.get_secret_value().encode("utf-8")

    @operation
    async def remember(
        self,
        access: MemoryAccess,
        *,
        target: MemoryScope,
        memory_key: str,
        content: str,
        category: str,
        request_id: str,
        expected_revision: int | None = None,
        expires_at: datetime | None = None,
    ) -> MemoryEntry:
        if not all(isinstance(x, str) and x.strip() for x in (memory_key, content, request_id)):
            raise ValueError("memory key, content and request ID are required")
        if category not in CATEGORIES:
            raise ValueError("invalid category")
        memory_key = self.config.memory_key_aliases.get(memory_key, memory_key)
        return await write.persist(
            self,
            access,
            target=target,
            memory_key=memory_key,
            content=content,
            category=category,
            request_id=request_id,
            expected_revision=expected_revision,
            expires_at=expires_at,
        )

    @operation
    async def get_entry(self, access: MemoryAccess, *, entry_id: str) -> MemoryEntry | None:
        if not entry_id:
            raise ValueError("entry ID is required")
        self._require_ready()
        deployment = self.config.memory_namespace
        scope = await entries.entry_scope(deployment, entry_id)
        if scope is None:
            return None
        await self._authorize(access, "get_entry", scope)
        return await entries.read(self, access, scope, entry_id=entry_id)

    @operation
    async def forget(
        self,
        access: MemoryAccess,
        *,
        entry_id: str,
        request_id: str,
        expected_revision: int | None = None,
    ) -> ErasureReceipt:
        if not entry_id or not request_id:
            raise ValueError("entry ID and request ID are required")
        self._require_ready()
        scope = await entries.entry_scope(self.config.memory_namespace, entry_id)
        if scope is None:
            raise ValueError("entry does not exist")
        await self._authorize(access, "forget", scope, write=True)
        return await erasure.erase_entry(
            self,
            access,
            scope,
            entry_id=entry_id,
            request_id=request_id,
            expected_revision=expected_revision,
        )

    @operation
    async def clear_scope(
        self,
        access: MemoryAccess,
        *,
        target: MemoryScope,
        expected_generation: int,
        request_id: str,
    ) -> ErasureReceipt:
        if not request_id or expected_generation < 0:
            raise ValueError("request ID and nonnegative generation are required")
        await self._authorize(access, "clear_scope", target, write=True)
        return await erasure.erase_scope(
            self,
            access,
            target=target,
            expected_generation=expected_generation,
            request_id=request_id,
        )

    @operation
    async def get_erasure_status(self, access: MemoryAccess, *, erasure_id: str) -> ErasureStatus:
        self._require_ready()
        return await erasure.status(self, access, erasure_id=erasure_id)

    @operation
    async def record_turn(
        self,
        access: MemoryAccess,
        turn: Turn,
        *,
        target: MemoryScope,
        trace_id: str | None = None,
        request_id: str,
    ) -> TurnReceipt:
        await self._authorize(access, "record_turn", target, write=True)
        prepared = prepare_turn(self, access, turn, target, trace_id, request_id)
        return await journal.append_turn(self, access, prepared, target=target)

    @operation
    async def seal_trace(self, access: MemoryAccess, *, trace_id: str, reason: str, request_id: str) -> TraceReceipt:
        if not trace_id or not reason or not request_id:
            raise ValueError("trace ID, reason and request ID are required")
        self._require_ready()
        return await journal.close_trace(self, access, trace_id=trace_id, reason=reason, request_id=request_id)

    @operation
    async def list_candidates(
        self,
        access: MemoryAccess,
        *,
        target: MemoryScope,
        limit: int = 20,
        cursor: str | None = None,
    ) -> CandidatePage:
        await self._authorize(access, "list_candidates", target)
        return await candidate_page(self, access, target=target, limit=limit, cursor=cursor)

    @operation
    async def accept_candidate(
        self,
        access: MemoryAccess,
        *,
        candidate_id: str,
        expected_revision: int,
        request_id: str,
    ) -> MemoryEntry:
        review = CandidateReview(self, access, candidate_id, expected_revision, request_id)
        return await review.decide(accept=True)

    @operation
    async def reject_candidate(
        self,
        access: MemoryAccess,
        *,
        candidate_id: str,
        expected_revision: int,
        request_id: str,
    ) -> CandidateReceipt:
        review = CandidateReview(self, access, candidate_id, expected_revision, request_id)
        return await review.decide(accept=False)

    @operation
    async def search(self, access: MemoryAccess, query: MemoryQuery) -> SearchResult:
        return await Search(self, access, query).run()

    @operation
    async def rebuild_index(
        self,
        access: MemoryAccess,
        *,
        target: MemoryScope,
        backend: str,
        request_id: str,
    ) -> str:
        """Queue an authorized rebuild; return the stable maintenance job ID."""
        if not request_id or backend not in self._writers or not callable(getattr(self._policy, "resolve", None)):
            raise ConfigurationError("rebuild requires a request ID, managed index and background policy")
        await self._authorize(access, "rebuild_index", target, write=True)
        return await rebuild.request(self, access, target=target, backend=backend, request_id=request_id)
