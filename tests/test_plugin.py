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
