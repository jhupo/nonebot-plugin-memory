"""Host-supplied model interfaces."""

from abc import abstractmethod
from dataclasses import dataclass
from typing import Literal, Protocol


@dataclass(frozen=True, slots=True)
class ModelResult:
    """Optional usage envelope. Never infer token counts from text length."""

    output: object
    input_tokens: int
    output_tokens: int

    def __post_init__(self):
        if any(type(n) is not int or n < 0 for n in (self.input_tokens, self.output_tokens)):
            raise ValueError("token counts must be nonnegative integers")


class ModelClient(Protocol):
    @abstractmethod
    async def generate_structured(
        self,
        *,
        purpose: Literal["extraction", "consolidation", "summary"],
        system: str,
        user: str,
    ) -> object: ...
