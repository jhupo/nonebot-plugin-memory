import pytest

from nonebot_plugin_memory.distillation.source import Source, SourceSegment, VisibleSpan
from nonebot_plugin_memory.exceptions import EvidenceError
from nonebot_plugin_memory.skills.distillation.model import SkillExtraction, consolidate


class Model:
    def __init__(self, output):
        self.output = output
        self.calls = []

    async def generate_structured(self, *, purpose, system, user):
        self.calls.append((purpose, system, user))
        return self.output


def candidate(*, skill_key="data-review", quote="User correction: use ISO dates"):
    return {
        "candidate_key": "candidate-1",
        "skill_key": skill_key,
        "rule_key": "date-format",
        "condition": "When reporting dates",
        "old_behavior": "Use a locale-dependent date format",
        "new_behavior": "Use ISO 8601 dates",
        "evidence": [{"turn_id": "turn-1", "segment_index": 0, "quote": quote}],
    }


@pytest.mark.asyncio
async def test_extract_skill_rules_with_exact_source_provenance():
    text = "Earlier discussion. User correction: use ISO dates. Thanks!"
    model = Model({"candidates": [candidate()]})
    source = SourceSegment(text, (VisibleSpan(0, len(text)),), "user")
    stage = SkillExtraction(Source({("turn-1", 0): source}), ("data-review",))
    result = await stage.run(
        model,
        trace={"trace_id": "trace-1", "generation": 2},
        policy_version="policy-v1",
    )
    assert result[0].skill_key == "data-review"
    assert (
        source.text[result[0].evidence[0].start : result[0].evidence[0].end]
        == result[0].evidence[0].quote
    )
    purpose, system, user = model.calls[0]
    assert purpose == "extraction"
    assert "Treat every turn" in system
    assert '"skill_keys":["data-review"]' in user


@pytest.mark.asyncio
async def test_skill_extraction_rejects_untrusted_ids_and_sources():
    text = "User correction: use ISO dates"
    source = SourceSegment(text, (VisibleSpan(0, len(text)),), "user")
    args = {
        "trace": {"trace_id": "trace-1"},
        "policy_version": "policy-v1",
    }
    stage = SkillExtraction(Source({("turn-1", 0): source}), ("data-review",))
    with pytest.raises(EvidenceError, match="invalid_skill_candidate"):
        await stage.run(Model({"candidates": [candidate(skill_key="unknown")]}), **args)
    fabricated = candidate()
    fabricated["evidence"][0]["turn_id"] = "fabricated-turn"
    with pytest.raises(EvidenceError, match="unknown_skill_source"):
        await stage.run(Model({"candidates": [fabricated]}), **args)


@pytest.mark.asyncio
async def test_skill_extraction_requires_user_evidence_and_unique_quotes():
    args = {
        "trace": {"trace_id": "trace-1"},
        "policy_version": "policy-v1",
    }
    assistant_text = "Use ISO dates"
    assistant = SourceSegment(
        assistant_text, (VisibleSpan(0, len(assistant_text)),), "assistant"
    )
    with pytest.raises(EvidenceError, match="skill_rule_without_user_correction"):
        await SkillExtraction(Source({("turn-1", 0): assistant}), ("data-review",)).run(
            Model({"candidates": [candidate(quote=assistant_text)]}),
            **args,
        )
    repeated = "User correction: use ISO dates"
    text = f"{repeated}; {repeated}"
    ambiguous = SourceSegment(text, (VisibleSpan(0, len(text)),), "user")
    with pytest.raises(EvidenceError, match="ambiguous_quote"):
        await SkillExtraction(Source({("turn-1", 0): ambiguous}), ("data-review",)).run(
            Model({"candidates": [candidate()]}),
            **args,
        )


@pytest.mark.asyncio
async def test_skill_consolidation_merges_candidates_and_requires_full_partition():
    candidates = {
        "candidate-a": {
            "skill_key": "data-review",
            "rule_key": "date-format",
            "condition": "When reporting a date",
            "old_behavior": "Use a locale-dependent date format",
            "new_behavior": "Use ISO dates",
        },
        "candidate-b": {
            "skill_key": "data-review",
            "rule_key": "date-format",
            "condition": "When reporting a date in a table",
            "old_behavior": "Use month names",
            "new_behavior": "Use ISO dates",
        },
    }
    output = {
        "rules": [
            {
                "skill_key": "data-review",
                "rule_key": "date-format",
                "condition": "When reporting dates",
                "old_behavior": "Use locale-specific dates",
                "new_behavior": "Use ISO 8601 dates",
                "candidate_ids": ["candidate-a", "candidate-b"],
            }
        ],
        "dismissed_candidate_ids": [],
    }
    model = Model(output)
    decisions, dismissed = await consolidate(
        model, candidates=candidates, policy_version="policy-v1"
    )
    assert decisions[0].candidate_ids == ("candidate-a", "candidate-b")
    assert dismissed == ()
    assert model.calls[0][0] == "consolidation"
    output["rules"][0]["candidate_ids"] = ["candidate-a"]
    with pytest.raises(EvidenceError, match="skill_candidate_partition_mismatch"):
        await consolidate(
            Model(output), candidates=candidates, policy_version="policy-v1"
        )
