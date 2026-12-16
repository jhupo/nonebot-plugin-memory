"""Exercise the real plugin loader and ORM outside pytest's shared NoneBot process."""

import os
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.parametrize("skill_enabled", (False, True))
def test_require_migration_and_lifespan(tmp_path, skill_enabled):
    scenario = Path(__file__).with_name("plugin_lifespan.py")
    env = dict(
        os.environ,
        PYTHONPATH=str(scenario.parents[1] / "src"),
        PYTHONUTF8="1",
        TEST_SKILL_ENABLED="1" if skill_enabled else "0",
    )
    result = subprocess.run(
        [sys.executable, str(scenario)],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        encoding="utf-8",
        timeout=45,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_library_api_annotations_resolve():
    import inspect
    from typing import get_type_hints

    import nonebot_plugin_memory as plugin
    from nonebot_plugin_memory.context import Context
    from nonebot_plugin_memory.skills import SkillDelivery, SkillMemory

    for name in plugin.__all__:
        assert hasattr(plugin, name)
    for cls in (
        plugin.Memory,
        Context,
        SkillMemory,
        SkillDelivery,
    ):
        for name, method in inspect.getmembers(cls, inspect.isfunction):
            if not name.startswith("_"):
                assert "return" in get_type_hints(method), name
                if name in cls.__dict__:
                    assert (
                        inspect.unwrap(method).__qualname__ == f"{cls.__name__}.{name}"
                    )


def test_design_contracts_match_public_signatures():
    """Parse the Markdown declarations as data, never execute the examples."""
    import ast
    import inspect
    import re

    import nonebot_plugin_memory as plugin
    from nonebot_plugin_memory.context import Context
    from nonebot_plugin_memory.skills import SkillDelivery, SkillMemory

    design = next((Path(__file__).parents[1] / "docs").glob("nonebot2-*.md")).read_text(
        encoding="utf-8"
    )
    contracts = {
        cls.__name__: cls
        for cls in (
            plugin.Memory,
            Context,
            SkillMemory,
            SkillDelivery,
            plugin.AccessPolicy,
        )
    }
    found = set()
    for block in re.findall(r"```python\n(.*?)```", design, flags=re.S):
        if not any(f"class {name}" in block for name in contracts):
            continue
        for cls in ast.parse(block).body:
            if not isinstance(cls, ast.ClassDef) or cls.name not in contracts:
                continue
            found.add(cls.name)
            for method in cls.body:
                if not isinstance(method, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    continue
                actual = getattr(contracts[cls.name], method.name)
                assert inspect.iscoroutinefunction(actual) == isinstance(
                    method, ast.AsyncFunctionDef
                )
                signature = inspect.signature(actual)
                args = method.args
                assert list(signature.parameters) == [
                    arg.arg for arg in (*args.args, *args.kwonlyargs)
                ], method.name
                assert [
                    p.name
                    for p in signature.parameters.values()
                    if p.kind == p.KEYWORD_ONLY
                ] == [arg.arg for arg in args.kwonlyargs]
                for arg, default in zip(args.kwonlyargs, args.kw_defaults, strict=True):
                    assert signature.parameters[arg.arg].default == (
                        inspect.Parameter.empty
                        if default is None
                        else ast.literal_eval(default)
                    )
                assert str(signature.return_annotation) == ast.unparse(
                    method.returns
                ), method.name
    assert found == set(contracts)


def test_explicit_provider_bases_reject_incomplete_implementations():
    import nonebot_plugin_memory as plugin
    from nonebot_plugin_memory.extensions import (
        ContextContributor,
        EventHandler,
        ExtensionTaskHandler,
        MemoryExtension,
    )
    from nonebot_plugin_memory.indexing import IndexWriter
    from nonebot_plugin_memory.monitoring import MeasuredModel
    from nonebot_plugin_memory.providers import ModelClient
    from nonebot_plugin_memory.retrieval import EmbeddingProvider, RetrievalBackend
    from nonebot_plugin_memory.retrieval.lexical import LexicalBackend
    from nonebot_plugin_memory.skills import SkillDelivery, SkillMemory

    for contract in (
        plugin.AccessPolicy,
        plugin.BackgroundPolicy,
        ModelClient,
        EmbeddingProvider,
        RetrievalBackend,
        IndexWriter,
        EventHandler,
        ContextContributor,
        ExtensionTaskHandler,
        SkillDelivery,
    ):
        incomplete = type("Incomplete", (contract,), {})
        with pytest.raises(TypeError, match="abstract"):
            incomplete()
    assert not LexicalBackend.__abstractmethods__
    assert not MeasuredModel.__abstractmethods__
    assert issubclass(SkillMemory, MemoryExtension)


def test_extension_base_does_not_claim_optional_capabilities():
    from nonebot_plugin_memory import Memory, MemoryConfig
    from nonebot_plugin_memory.exceptions import ConfigurationError
    from nonebot_plugin_memory.extensions import MemoryExtension, describe_extension

    class Notes(MemoryExtension):
        name = "notes"

    notes = Notes()
    spec = describe_extension(notes)
    assert not spec.erase and not spec.event_types and not spec.task_types
    assert not hasattr(notes, "contribute")
    memory = Memory(config=MemoryConfig())
    notes.event_types = frozenset({"trace.sealed"})
    with pytest.raises(ConfigurationError, match="on_event"):
        memory.register_extension(notes)
    notes.event_types = frozenset()
    notes.task_types = frozenset({"index"})
    with pytest.raises(ConfigurationError, match="run_task"):
        memory.register_extension(notes)
    notes.task_types = frozenset()
    notes.tables = (object(),)
    with pytest.raises(ConfigurationError, match="erase"):
        memory.register_extension(notes)


@pytest.mark.asyncio
async def test_extension_metadata_validation_receives_immutable_input():
    from datetime import datetime, timedelta, timezone

    from nonebot_plugin_memory import (
        AccessPolicy,
        Memory,
        MemoryAccess,
        MemoryConfig,
        MemoryScope,
        Turn,
        TurnSegment,
    )
    from nonebot_plugin_memory.extensions import MemoryExtension

    class Policy(AccessPolicy):
        async def check(self, access, *, action, scope):
            assert action == "record_turn"

    class Notes(MemoryExtension):
        name = "notes"

        def validate_turn_metadata(self, metadata):
            assert set(metadata) == {"source"}
            with pytest.raises(TypeError):
                metadata["source"] = "other"
            if metadata["source"] != "host":
                raise ValueError("unknown note source")

    memory = Memory(
        config=MemoryConfig(
            memory_digest_key="demo", memory_retention={"trace_days": 1}
        )
    )
    memory.use_access_policy(Policy())
    memory.register_extension(Notes())
    target = MemoryScope("demo", "one")
    now = datetime.now(timezone.utc)
    access = MemoryAccess(
        "p",
        "c",
        ("p",),
        (target,),
        (target,),
        frozenset({"record_turn"}),
        "v",
        "g",
        now + timedelta(hours=1),
        "r",
    )
    turn = Turn(
        "t",
        "evt",
        "user",
        "p",
        ("p",),
        now,
        (TurnSegment("text", "hello"),),
        metadata={
            "extensions": {"notes": {"source": "unknown"}, "other": {"private": True}}
        },
    )
    await memory.start()
    try:
        with pytest.raises(ValueError, match="unknown note source"):
            await memory.record_turn(access, turn, target=target, request_id="turn")
    finally:
        await memory.stop()


@pytest.mark.parametrize("review", [False, True])
def test_distillation_example_uses_real_background_workers(tmp_path, review):
    root = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "examples.distillation",
            *(["--review"] if review else []),
        ],
        cwd=tmp_path,
        env=dict(
            os.environ,
            PYTHONUTF8="1",
            PYTHONPATH=os.pathsep.join((str(root), str(root / "src"))),
        ),
        capture_output=True,
        encoding="utf-8",
        timeout=45,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert [
        line
        for line in result.stdout.splitlines()
        if line.startswith(("Model:", "Review:", "Next call:"))
    ] == [
        "Model: extraction",
        "Model: consolidation",
        "Review: needs_confirmation" if review else "Review: auto",
        "Model: summary",
        "Next call: [summary:account:demo:1] Please keep replies concise.",
    ]
