"""Register the plugin catalog without replacing the application's language."""

from pathlib import Path

from tarina.lang import lang

from .model import Lang

# Tarina re-detects the OS locale when loading a catalog.
_selected = lang.current
try:
    lang.load(Path(__file__).parent)
finally:
    if lang.current != _selected:
        lang.select(_selected)

__all__ = ("Lang",)
