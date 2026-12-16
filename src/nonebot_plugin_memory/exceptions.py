"""Exceptions raised by the memory plugin."""

from .i18n import Lang


class MemoryPluginError(Exception):
    """Base error for memory operations with a locale-aware public message."""

    message = Lang.nbp_memory.error.storage

    request_id: str | None = None
    retryable = False

    @property
    def code(self) -> str:
        return self.message.type.removeprefix("error.")


class ConfigurationError(MemoryPluginError):
    """A required capability is unavailable or misconfigured."""

    message = Lang.nbp_memory.error.invalid_configuration


class AccessDeniedError(MemoryPluginError):
    """The provided authority does not permit the requested operation."""

    message = Lang.nbp_memory.error.access_denied


class MemoryNotReadyError(MemoryPluginError):
    """The memory instance is not ready for business operations."""

    retryable = True
    message = Lang.nbp_memory.error.memory_not_ready


# Only library-defined validation codes may enter durable job diagnostics.
_EVIDENCE_CODES = frozenset("""
ambiguous_quote candidate_too_large cross_skill_merge
duplicate_candidate_key duplicate_skill_candidate duplicate_skill_rule
duplicate_target empty_context excessive_model_items
excessive_model_nesting explicit_without_user_source incomplete_extraction
invalid_candidate invalid_candidate_ids invalid_confidence
invalid_decision invalid_decision_action invalid_decision_content
invalid_decisions invalid_extraction invalid_observed_at
invalid_reference invalid_skill_candidate invalid_skill_consolidation
invalid_skill_evidence invalid_skill_extraction invalid_skill_rule
invalid_slug invalid_target invalid_upsert
invalid_visible_spans invented_skill_rule_key missing_evidence
model_field_too_long quote_not_found sensitive_content
skill_candidate_partition_mismatch skill_rule_without_user_correction success_without_terminal_evidence
too_many_candidates unassigned_candidates unknown_candidate_or_key
unknown_skill_candidate unknown_skill_source unknown_source
unsupported_timestamp
""".split())


class EvidenceError(MemoryPluginError):
    """A model-produced evidence reference cannot be validated."""

    message = Lang.nbp_memory.error.invalid_evidence

    def __init__(self, reason: str) -> None:
        self.reason = reason if reason in _EVIDENCE_CODES else self.code
        super().__init__(reason)


class RevisionConflictError(MemoryPluginError):
    """The current state differs from the caller's expected revision."""

    message = Lang.nbp_memory.error.revision_conflict


class IdempotencyConflictError(MemoryPluginError):
    """A request identifier was reused for different input."""

    message = Lang.nbp_memory.error.idempotency_conflict


class RetrievalUnavailableError(MemoryPluginError):
    """The requested retrieval mode is unavailable."""

    retryable = True
    message = Lang.nbp_memory.error.retrieval_unavailable


class ContextRenderError(MemoryPluginError):
    """Required context could not be represented safely."""

    message = Lang.nbp_memory.error.context_render


class ExtensionUnavailableError(MemoryPluginError):
    """A required extension capability is unavailable."""

    message = Lang.nbp_memory.error.extension_unavailable


class StorageError(MemoryPluginError):
    """The persistence layer could not complete an operation."""

    retryable = True
