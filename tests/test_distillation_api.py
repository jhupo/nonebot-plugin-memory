import pytest


@pytest.mark.asyncio
async def test_distillation_model_calls_validate_and_filter_sources():
    from nonebot_plugin_memory.distillation.consolidation import Consolidation
    from nonebot_plugin_memory.distillation.extraction import Extraction
    from nonebot_plugin_memory.distillation.source import (
        Source,
        SourceSegment,
        VisibleSpan,
    )
    from nonebot_plugin_memory.exceptions import EvidenceError

    class Model:
        async def generate_structured(self, *, purpose, system, user):
            self.purpose, self.system, self.user = purpose, system, user
            if purpose == "extraction":
                return {
                    "rollout_summary": "",
                    "rollout_slug": "",
                    "raw_memory": "",
                    "candidates": [],
                }
            return {"decisions": []}

    model = Model()
    source = SourceSegment("secret and visible", (VisibleSpan(11, 18),), "user")
    result = await Extraction(Source({("t", 0): source})).run(
        model, trace={"trace_id": "t"}, policy_version="p"
    )
    assert result.candidates == () and model.purpose == "extraction"
    assert "secret" not in model.user and "visible" in model.user
    batch = Consolidation(
        {"mode": "incremental", "candidates": [], "entries": []},
        ({"private-evidence": []}, ()),
    )
    assert await batch.run(model, policy_version="p") == ()
    assert model.purpose == "consolidation"
    assert "private-evidence" not in model.user

    class BadModel:
        async def generate_structured(self, **kwargs):
            return {"decisions": "bad"}

    with pytest.raises(EvidenceError):
        await batch.run(BadModel(), policy_version="p")


def test_context_values_copy_mutable_inputs():
    from nonebot_plugin_memory.types import ContextBudget, SearchResult

    extension_tokens = {"skill": 5}
    watermarks = {"keyword": 1}
    budget = ContextBudget(10, 5, extension_tokens, len)
    result = SearchResult((), (), (), watermarks, False, None)
    extension_tokens["skill"] = 999
    watermarks["keyword"] = 999
    assert budget.extension_tokens["skill"] == 5
    assert result.index_watermarks["keyword"] == 1
    with pytest.raises(TypeError):
        budget.extension_tokens["skill"] = 7


def test_windows_filter_before_splitting_and_preserve_original_code_points():
    from types import SimpleNamespace

    from nonebot_plugin_memory.distillation.source import (
        Source,
        SourceSegment,
        visible_spans,
    )

    text = "中🙂\npassword=hidden\nOK"
    sources = {
        ("t", 0): SourceSegment(text, tuple(visible_spans(text)), "user"),
        ("t", 1): SourceSegment(
            "done", tuple(visible_spans("done")), "tool", "run", "success"
        ),
    }
    batches = list(
        Source(sources).windows(
            SimpleNamespace(trace_id="t", revision=1, generation=0, end_reason="done"),
            SimpleNamespace(scope_id="s"),
            {},
            4,
        )
    )
    assert len(batches) == 3
    assert batches[0][1]["included_ranges"] == [["t", 0, 0, 3], ["t", 0, 18, 19]]
    assert all(
        meta["input_truncated"]
        and meta["window_index"] == i
        and meta["window_count"] == 3
        for i, (_, meta) in enumerate(batches)
    )
    assert (
        "".join(
            span["text"]
            for batch, _ in batches
            for item in batch.segments()
            for span in item["visible"]
        )
        == "中🙂\n\nOKdone"
    )
    assert batches[-1][1]["terminal_metadata"]["runs"][0]["outcome"] == "success"


def test_success_requires_terminal_evidence_and_sensitive_outputs_are_refused():
    from dataclasses import replace

    from nonebot_plugin_memory.distillation.extraction import Extraction
    from nonebot_plugin_memory.distillation.source import (
        Source,
        SourceSegment,
        VisibleSpan,
    )
    from nonebot_plugin_memory.exceptions import EvidenceError

    source = SourceSegment("done", (VisibleSpan(0, 4),), "tool", "run")
    data = {
        "rollout_summary": "summary",
        "raw_memory": "notes",
        "rollout_slug": "task",
        "candidates": [
            dict(
                candidate_key="c",
                memory_key="key",
                content="processed",
                category="experience",
                basis="inferred",
                outcome="success",
                confidence=0.8,
                observed_at=None,
                evidence=[dict(turn_id="t", segment_index=0, quote="done")],
            )
        ],
    }
    with pytest.raises(EvidenceError):
        Extraction(Source({("t", 0): source})).validate(data)
    sources = {("t", 0): replace(source, outcome="success")}
    assert Extraction(Source(sources)).validate(data).candidates[0].outcome == "success"
    with pytest.raises(EvidenceError):
        Extraction(Source(sources)).validate(dict(data, raw_memory="api_key=private"))
