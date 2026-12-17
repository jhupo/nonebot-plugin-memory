import inspect
import os
import subprocess
import sys
from pathlib import Path
from typing import get_type_hints

from nonebot_plugin_memory import Memory


def test_library_api_annotations_resolve():
    for name, fn in inspect.getmembers(Memory, inspect.isfunction):
        if not name.startswith("_"):
            assert "return" in get_type_hints(fn)


def test_require_migration_and_lifespan(tmp_path):
    root = Path(__file__).parents[1]
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([str(root / "src"), str(root)]), PYTHONUTF8="1")
    result = subprocess.run(
        [sys.executable, "-m", "examples.extraction"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        encoding="utf8",
        timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_setup_is_frozen_only_after_successful_startup():
    from unittest.mock import Mock

    import pytest

    from nonebot_plugin_memory import MemoryConfig
    from nonebot_plugin_memory.exceptions import MemoryNotReadyError

    memory = Memory(MemoryConfig(memory_recall_mode="semantic"))
    group = Mock()
    with pytest.raises(MemoryNotReadyError):
        memory._start(group)
    group.start_soon.assert_not_called()
    embeddings = Mock(model_id="model-v1")
    memory.use_embeddings(embeddings)
    memory._start(group)
    for setup, value in (
        (memory.use_embeddings, embeddings),
        (memory.use_model, Mock()),
        (memory.use_token_counter, len),
    ):
        with pytest.raises(RuntimeError, match="before startup"):
            setup(value)
