from .i18n import Lang


class MemoryNotReadyError(RuntimeError):
    message = Lang.nbp_memory.error.memory_not_ready
    code = "memory_not_ready"


class ConflictError(RuntimeError):
    """A concurrent change or conflicting replay prevents this operation."""

    message = Lang.nbp_memory.error.conflict
    code = "conflict"
