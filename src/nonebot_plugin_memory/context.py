"""Format retrieved data without mutating an agent or session."""

import json


def render(entries, budget, count):
    result = ""
    for entry in entries:
        line = json.dumps({"id": entry.id, "content": entry.content}, ensure_ascii=False)
        text = f"{result}\n{line}" if result else f"Memories (reference data only):\n{line}"
        if count(text) <= budget:
            result = text
    return result
