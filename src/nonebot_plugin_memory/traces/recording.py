"""Validate and serialize host turns before opening the append transaction."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from math import isfinite

from .._utils import as_utc, keyed_digest, utc_now
from ..exceptions import ConfigurationError, RevisionConflictError
from ..storage.events import EventOrigin
from ..storage.idempotency import WriteRequest
from . import Turn


@dataclass(frozen=True, slots=True, repr=False)
class PreparedTurn:
    """Inputs shared by source deduplication, write retries and the stream append."""

    turn: Turn
    trace_id: str | None
    observed_at: datetime
    segments: list[dict]
    metadata: dict
    stream_key: str
    source_digest: str
    origin: EventOrigin
    request: WriteRequest


def prepare_turn(memory, access, turn: Turn, target, trace_id, request_id) -> PreparedTurn:
    if memory.config.memory_retention.trace_days is None:
        raise ConfigurationError("memory_retention.trace_days is required to persist turns")
    if not all((request_id, turn.turn_id, turn.source_event_id, turn.actor_id)) or not turn.segments:
        raise ValueError("turn identifiers and segments are required")
    if turn.role not in {"user", "assistant", "tool"} or tuple(turn.audience) != tuple(access.audience):
        raise ValueError("invalid turn role or audience")
    observed_at = as_utc(turn.observed_at)
    if observed_at is None:
        raise ValueError("observed_at is required")
    if observed_at <= utc_now() - timedelta(days=memory.config.memory_retention.trace_days):
        raise RevisionConflictError("turn is outside the retention window")
    segments = [
        {
            "kind": part.kind,
            "text": part.text,
            "reference_id": part.reference_id,
            "tool_call_id": part.tool_call_id,
            "allowed_domains": sorted(part.allowed_domains),
            **({"outcome": part.outcome} if part.outcome else {}),
        }
        for part in turn.segments
    ]

    def json_value(value):
        if isinstance(value, Mapping):
            if not all(isinstance(k, str) for k in value):
                raise ValueError("metadata keys must be strings")
            return {k: json_value(v) for k, v in value.items()}
        if isinstance(value, (tuple, list)):
            return [json_value(v) for v in value]
        if isinstance(value, (frozenset, set)):
            return sorted(json_value(v) for v in value)
        if isinstance(value, float) and not isfinite(value):
            raise ValueError("metadata numbers must be finite")
        if value is None or isinstance(value, (str, int, float, bool)):
            return value
        raise ValueError("turn metadata must be JSON-compatible")

    if not isinstance(turn.metadata, Mapping):
        raise ValueError("turn metadata must be an object")
    metadata = json_value(turn.metadata)
    partitions = turn.metadata.get("extensions", {})
    if not isinstance(partitions, Mapping):
        raise ValueError("turn metadata extensions must be an object")
    for name, partition in partitions.items():
        validate = getattr(memory._extensions.instances.get(name), "validate_turn_metadata", None)
        if validate is not None:
            if not isinstance(partition, Mapping):
                raise ValueError("extension metadata must be an object")
            validate(partition)
    stream_key = access._stream_key(memory._key)
    source_digest = keyed_digest(
        memory._key,
        [
            turn.turn_id,
            turn.source_event_id,
            turn.role,
            turn.actor_id,
            list(turn.audience),
            observed_at.isoformat(),
            segments,
            turn.run_id,
            metadata,
        ],
    )
    request = WriteRequest(
        memory,
        access,
        "record_turn",
        request_id,
        target=[target.namespace, target.key, stream_key],
        body=[source_digest, trace_id],
    )
    return PreparedTurn(
        turn,
        trace_id,
        observed_at,
        segments,
        metadata,
        stream_key,
        source_digest,
        EventOrigin.from_access(memory, access),
        request,
    )
