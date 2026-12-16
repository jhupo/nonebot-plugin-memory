"""Extension contributions are isolated, bounded and validated before merging."""

import asyncio

from ..config import ExtensionConfig
from ..exceptions import (
    AccessDeniedError,
    ContextRenderError,
    ExtensionUnavailableError,
)
from ..types import ContextFragment

_DEFAULT = ExtensionConfig()


async def contributions(memory, access, inputs):
    options = memory.config.memory_extensions

    async def collect(name):
        extension = memory._extensions.instances.get(name)
        contributor = getattr(extension, "contribute", None)
        if not callable(contributor):
            raise ExtensionUnavailableError(f"context contributor {name!r} is unavailable")
        config = options.get(name, _DEFAULT)
        try:
            async with asyncio.timeout(config.timeout_seconds):
                provided = await contributor(access, run=inputs[name])
        except TimeoutError as exc:
            if config.required or name == "skill":
                raise ExtensionUnavailableError(f"required contributor {name!r} timed out") from exc
            return None
        if not isinstance(provided, (tuple, list)):
            raise TypeError("expected a sequence of context fragments")
        for fragment in provided:
            if not isinstance(fragment, ContextFragment):
                raise TypeError("expected a ContextFragment")
            if not fragment.references or not fragment.content or not fragment.fragment_id:
                raise ContextRenderError("missing context provenance or content")
            if any(ref.scope not in access.readable_scopes for ref in fragment.references):
                raise AccessDeniedError("contributor returned an unauthorized scope")
            if fragment.precedence not in {"normal", "override"} or (
                fragment.precedence == "override"
                and (
                    name != "skill"
                    or not fragment.required
                    or not fragment.anchor
                    or not fragment.supersedes
                    or any(ref.domain != "skill_override" for ref in fragment.references)
                )
            ):
                raise ContextRenderError("invalid override attribution")
        return tuple(provided)

    names = sorted(inputs, key=lambda n: (-options.get(n, _DEFAULT).priority, n))
    results = await asyncio.gather(*(collect(n) for n in names), return_exceptions=True)
    items: list[tuple[str, ContextFragment]] = []
    degraded = []
    for name, result in zip(names, results, strict=True):
        if isinstance(result, BaseException):
            raise result
        if result is None:
            degraded.append(name)
        else:
            items.extend((name, fragment) for fragment in result)
    return items, degraded
