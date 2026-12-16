from dataclasses import replace

import pytest

from examples.host_context import render_instructions
from nonebot_plugin_memory import MemoryContext
from nonebot_plugin_memory.exceptions import ContextRenderError
from nonebot_plugin_memory.types import ContextFragment


def test_required_corrections_are_rendered_at_their_own_anchors():
    rule = ContextFragment(
        "logs:3",
        "use UTC",
        "skill",
        (),
        precedence="override",
        anchor="logs",
        supersedes=("logs:2",),
        applicability="during review",
        required=True,
    )

    def render(fragment=rule, *, tokens=1024, server=False):
        return render_instructions(
            "policy",
            {"logs": "read logs", "other": "unrelated"},
            MemoryContext((fragment,), 0, (), ()),
            count_tokens=len,
            max_tokens=tokens,
            server_history=server,
        )

    instructions = render()
    assert instructions.startswith("policy\nread logs\nLocal correction:")
    assert (
        instructions.endswith("\nunrelated")
        and "logs:2" in instructions
        and "logs:3" in instructions
    )
    for change in ({"anchor": "missing"}, {"supersedes": ()}, {"required": False}):
        with pytest.raises(ContextRenderError):
            render(replace(rule, **change))
    with pytest.raises(ContextRenderError):
        render(tokens=len(instructions) - 1)
    with pytest.raises(ContextRenderError):
        render(server=True)
