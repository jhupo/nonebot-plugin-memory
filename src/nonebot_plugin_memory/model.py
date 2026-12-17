from typing import Protocol


class LanguageModel(Protocol):
    async def generate(self, *, instructions: str, input: str, schema: dict[str, object]) -> dict[str, object]: ...


class EmbeddingModel(Protocol):
    @property
    def model_id(self) -> str:
        """Stable identifier including the embedding version and dimensions."""
        ...

    async def embed(self, texts: list[str]) -> list[list[float]]: ...
