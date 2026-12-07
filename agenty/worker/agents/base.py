from abc import ABC, abstractmethod
from typing import Any, Protocol


class AgentHost(Protocol):
    def ready(self) -> None: ...
    def emit(self, kind: str, data: dict[str, Any]) -> None: ...
    def complete(self, result: dict[str, Any]) -> None: ...
    async def ask(self, kind: str, details: dict[str, Any]) -> dict[str, Any]: ...


class Agent(ABC):
    def __init__(self, worker: AgentHost, model: str | None):
        self.worker = worker
        self.model = model

    @abstractmethod
    async def run(self) -> None:
        """Own the provider session until shutdown and signal when it is ready."""

    @abstractmethod
    async def send(self, text: str) -> None:
        """Accept one turn and report its eventual outcome through the host."""

    @abstractmethod
    async def interrupt(self) -> bool:
        """Request cancellation and return whether there was a turn to interrupt."""
