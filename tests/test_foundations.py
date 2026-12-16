from datetime import datetime, timedelta, timezone

import pytest

from nonebot_plugin_memory.distillation.source import (
    Evidence,
    VisibleSpan,
    locate_evidence,
)
from nonebot_plugin_memory.exceptions import AccessDeniedError, EvidenceError
from nonebot_plugin_memory.scope import MemoryAccess, MemoryScope


def test_locate_unicode_and_overlapping_text():
    text = "开头 e\u0301🙂\n引用 and 引用结尾"
    value = locate_evidence(
        Evidence("t", 0, "引用", prefix="🙂\n"),
        original=text,
        visible=(VisibleSpan(0, len(text)),),
    )
    assert text[value.start : value.end] == "引用"
    assert value.start == 7


@pytest.mark.parametrize(
    "quote,spans,reason",
    [
        ("a", (VisibleSpan(0, 3),), "ambiguous_quote"),
        ("ab", (VisibleSpan(0, 1), VisibleSpan(1, 3)), "quote_not_found"),
        ("", (VisibleSpan(0, 3),), "invalid_reference"),
        ("b", (VisibleSpan(0, 4),), "invalid_visible_spans"),
    ],
)
def test_evidence_is_fail_closed(quote, spans, reason):
    with pytest.raises(EvidenceError) as error:
        locate_evidence(Evidence("t", 0, quote), original="aba", visible=spans)
    assert error.value.reason == reason


class Policy:
    def __init__(self):
        self.calls = []

    async def check(self, access, *, action, scope):
        self.calls.append((action, scope))


def access(scope, *, expires=None):
    return MemoryAccess(
        "p",
        "c",
        ("p",),
        (scope,),
        (scope,),
        frozenset({"read"}),
        "v1",
        "grant",
        expires or datetime.now(timezone.utc) + timedelta(minutes=1),
        "r",
    )


@pytest.mark.asyncio
async def test_authorization_deduplicates_only_within_phase():
    scope = MemoryScope("test", "a")
    policy = Policy()
    value = access(scope)
    await value._check(policy, "read", scope, scope)
    await value._check(policy, "read", scope)
    assert policy.calls == [("read", scope)] * 2
    with pytest.raises(AccessDeniedError):
        await value._check(policy, "read", scope, MemoryScope("test", "other"))
    assert len(policy.calls) == 2
    with pytest.raises(AccessDeniedError):
        await access(scope, expires=datetime.now(timezone.utc))._check(
            policy, "read", scope
        )


@pytest.mark.asyncio
async def test_policy_failure_is_denied_and_not_cached():
    class FailingPolicy:
        async def check(self, access, *, action, scope):
            raise TimeoutError("policy unavailable")

    scope = MemoryScope("test", "a")
    with pytest.raises(AccessDeniedError) as error:
        await access(scope)._check(FailingPolicy(), "read", scope)
    assert isinstance(error.value.__cause__, TimeoutError)


def test_input_snapshots_do_not_follow_mutable_inputs():
    from nonebot_plugin_memory.traces import Turn, TurnSegment

    scope = MemoryScope("test", "a")
    audiences = ["p"]
    scopes = [scope]
    actions = {"read"}
    value = MemoryAccess(
        "p",
        "c",
        audiences,
        scopes,
        scopes,
        actions,
        "v",
        "g",
        datetime.now(timezone.utc) + timedelta(minutes=1),
        "r",
    )
    metadata = {"extension": {"items": ["before"]}}
    turn = Turn(
        "t",
        "e",
        "user",
        "p",
        audiences,
        datetime.now(timezone.utc),
        [TurnSegment("text", "hello")],
        metadata=metadata,
    )
    audiences.append("other")
    scopes.clear()
    actions.clear()
    metadata["extension"]["items"].append("after")
    assert value.audience == ("p",)
    assert value.readable_scopes == (scope,)
    assert value.actions == frozenset({"read"})
    assert turn.metadata["extension"]["items"] == ("before",)


def test_query_validates_modes_and_snapshots_scopes():
    from nonebot_plugin_memory.types import MemoryQuery

    scopes = [MemoryScope("test", "scope")]
    query = MemoryQuery(scopes=scopes)
    scopes.clear()
    assert query.scopes == (MemoryScope("test", "scope"),)
    with pytest.raises(ValueError):
        MemoryQuery(mode="vector")
    with pytest.raises(ValueError):
        MemoryQuery(top_k=0)


def test_extraction_requires_visible_user_evidence_and_rejects_offsets():
    from nonebot_plugin_memory.distillation.extraction import Extraction
    from nonebot_plugin_memory.distillation.source import Source, SourceSegment

    source = {("t", 0): SourceSegment("visible secret", (VisibleSpan(0, 7),), "user")}
    candidate = dict(
        candidate_key="1",
        memory_key="language",
        category="preference",
        content="visible",
        observed_at=None,
        evidence=[dict(turn_id="t", segment_index=0, quote="visible")],
        basis="explicit",
        outcome="not_applicable",
        confidence=0.9,
    )
    result = dict(
        rollout_summary="summary",
        rollout_slug="slug",
        raw_memory="memory",
        candidates=[candidate],
    )
    assert (
        Extraction(Source(source)).validate(result).candidates[0].evidence[0].end == 7
    )
    candidate["evidence"][0]["quote"] = "secret"
    with pytest.raises(EvidenceError):
        Extraction(Source(source)).validate(result)
    candidate["evidence"][0]["quote"] = "visible"
    candidate["evidence"][0]["start"] = 0
    with pytest.raises(EvidenceError):
        Extraction(Source(source)).validate(result)


def test_consolidation_requires_exact_candidate_and_target_snapshot():
    from nonebot_plugin_memory.distillation.consolidation import Consolidation

    batch = Consolidation(
        {
            "candidates": [{"candidate_id": "c", "memory_key": "key"}],
            "entries": [
                {"entry_id": "entry", "memory_key": "key", "expected_revision": 3}
            ],
        },
        ({}, ()),
    )
    decision = dict(
        candidate_ids=["c"],
        action="attach_evidence",
        memory_key="key",
        target_entry_id="entry",
        expected_revision=3,
        category=None,
        content=None,
        evidence_candidate_ids=["c"],
        reason="same fact",
    )
    assert len(batch.validate({"decisions": [decision]})) == 1
    decision["expected_revision"] = 2
    with pytest.raises(EvidenceError):
        batch.validate({"decisions": [decision]})
    with pytest.raises(EvidenceError):
        batch.validate({"decisions": []})
