"""Evidence matching over text explicitly made visible to a model."""

from __future__ import annotations

import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, replace
from datetime import datetime

from ..exceptions import EvidenceError


@dataclass(frozen=True, slots=True)
class VisibleSpan:
    """A contiguous visible interval of an original normalized segment."""

    start: int
    end: int


@dataclass(frozen=True, slots=True)
class Evidence:
    turn_id: str
    segment_index: int
    quote: str
    prefix: str | None = None
    suffix: str | None = None


@dataclass(frozen=True, slots=True)
class LocatedEvidence:
    turn_id: str
    segment_index: int
    start: int
    end: int
    quote: str


def locate_evidence(evidence: Evidence, *, original: str, visible: tuple[VisibleSpan, ...]) -> LocatedEvidence:
    """Find a unique exact quote entirely within an authorized visible span."""
    if not evidence.turn_id or evidence.segment_index < 0 or not evidence.quote:
        raise EvidenceError("invalid_reference")
    if evidence.prefix == "" or evidence.suffix == "":
        raise EvidenceError("empty_context")
    before = evidence.prefix or ""
    needle = before + evidence.quote + (evidence.suffix or "")
    previous_end = 0
    match = None
    for span in visible:
        if not previous_end <= span.start < span.end <= len(original):
            raise EvidenceError("invalid_visible_spans")
        previous_end = span.end
        offset = original.find(needle, span.start, span.end)
        if offset < 0:
            continue
        # Search from the next character so overlapping occurrences count too.
        if match is not None or original.find(needle, offset + 1, span.end) >= 0:
            raise EvidenceError("ambiguous_quote")
        match = offset + len(before)
    if match is None:
        raise EvidenceError("quote_not_found")
    return LocatedEvidence(
        evidence.turn_id,
        evidence.segment_index,
        match,
        match + len(evidence.quote),
        evidence.quote,
    )


# Conservative baseline only. Hosts must classify domain-specific sensitive content
# and withhold permission for those segments before recording them.
_SENSITIVE = re.compile(
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?(?:-----END [A-Z ]*PRIVATE KEY-----|\Z)"
    r"|\b(?:password|passwd|api[_ -]?key|access[_ -]?token|client[_ -]?secret|authorization)\b"
    r"[\"']?\s*[:=]\s*[^\r\n]+|\bbearer\s+\S+|\bsk-[\w-]{16,}",
    re.IGNORECASE,
)


def visible_spans(text):
    start = 0
    for match in _SENSITIVE.finditer(text):
        if start < match.start():
            yield VisibleSpan(start, match.start())
        start = match.end()
    if start < len(text):
        yield VisibleSpan(start, len(text))


def validate_content(value, *, depth=0):
    if depth > 16:
        raise EvidenceError("excessive_model_nesting")
    if isinstance(value, str):
        if len(value) > 65536:
            raise EvidenceError("model_field_too_long")
        if _SENSITIVE.search(value):
            raise EvidenceError("sensitive_content")
    elif isinstance(value, (list, tuple, Mapping)):
        if len(value) > 4096:
            raise EvidenceError("excessive_model_items")
        for item in value.values() if isinstance(value, Mapping) else value:
            validate_content(item, depth=depth + 1)


@dataclass(frozen=True, slots=True)
class SourceSegment:
    text: str
    visible: tuple[VisibleSpan, ...]
    role: str
    run_id: str | None = None
    outcome: str | None = None


@dataclass(frozen=True, slots=True)
class Source:
    """Authorized segments for one trace or window, keyed by original position."""

    parts: Mapping[tuple[str, int], SourceSegment]

    def locate(
        self, reference, *, invalid="invalid_reference", unknown="unknown_source"
    ) -> tuple[LocatedEvidence, SourceSegment]:
        """Parse one quoted model citation; role and outcome rules belong to each domain."""
        if (
            not isinstance(reference, dict)
            or not {"turn_id", "segment_index", "quote"} <= reference.keys()
            or reference.keys() - {"turn_id", "segment_index", "quote", "prefix", "suffix"}
            or not isinstance(reference["turn_id"], str)
            or type(reference["segment_index"]) is not int
            or not isinstance(reference["quote"], str)
            or any(reference.get(k) is not None and not isinstance(reference[k], str) for k in ("prefix", "suffix"))
        ):
            raise EvidenceError(invalid)
        source = self.parts.get((reference["turn_id"], reference["segment_index"]))
        if source is None:
            raise EvidenceError(unknown)
        ref = Evidence(**reference)
        return locate_evidence(ref, original=source.text, visible=source.visible), source

    def segments(self) -> list[dict]:
        items = []
        for (turn_id, index), source in self.parts.items():
            if not turn_id or type(index) is not int or index < 0 or source.role not in {"user", "assistant", "tool"}:
                raise ValueError("invalid extraction source")
            previous = 0
            visible = []
            for span in source.visible:
                if not previous <= span.start < span.end <= len(source.text):
                    raise ValueError("invalid source visibility")
                visible.append({"start": span.start, "text": source.text[span.start : span.end]})
                previous = span.end
            if visible:
                items.append(
                    {
                        "turn_id": turn_id,
                        "segment_index": index,
                        "role": source.role,
                        "visible": visible,
                    }
                )
        return items

    def _split(self, limit: int) -> Iterator[dict[tuple[str, int], SourceSegment]]:
        batch: dict[tuple[str, int], SourceSegment] = {}
        remaining = limit
        for key, source in self.parts.items():
            for span in source.visible:
                start = span.start
                while start < span.end:
                    end = min(start + remaining, span.end)
                    spans = batch[key].visible if key in batch else ()
                    batch[key] = replace(source, visible=(*spans, VisibleSpan(start, end)))
                    remaining -= end - start
                    start = end
                    if not remaining:
                        yield batch
                        batch = {}
                        remaining = limit
        if batch:
            yield batch

    def windows(self, trace, scope, times: Mapping[str, datetime], limit: int) -> Iterator[tuple[Source, dict]]:
        if limit <= 0:
            raise ValueError("positive evidence window required")
        total = sum(span.end - span.start for source in self.parts.values() for span in source.visible)
        count = (total + limit - 1) // limit
        for index, batch in enumerate(self._split(limit)):
            ids = dict.fromkeys(key[0] for key in batch)
            yield (
                Source(batch),
                {
                    "trace_id": trace.trace_id,
                    "sealed_revision": trace.revision,
                    "generation": trace.generation,
                    "target_scope": scope.scope_id,
                    "input_truncated": count > 1,
                    "window_index": index,
                    "window_count": count,
                    "included_ranges": [
                        [turn, segment, span.start, span.end]
                        for (turn, segment), item in batch.items()
                        for span in item.visible
                    ],
                    "terminal_metadata": {
                        "end_reason": trace.end_reason,
                        "runs": [
                            {
                                "turn_id": turn,
                                "run_id": item.run_id,
                                "outcome": item.outcome,
                            }
                            for (turn, _), item in batch.items()
                            if item.run_id or item.outcome
                        ],
                    },
                    "observed_at": {key: times[key].isoformat() for key in ids if key in times},
                },
            )
