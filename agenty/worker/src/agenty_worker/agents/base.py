from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any, Protocol

from ..turn import Turn, TurnStatus


class ProviderRefused(Exception):
    """The provider acknowledged a request with an explicit rejection."""


class AgentHost(Protocol):
    turn: Turn
    policy: str

    @property
    def turn_id(self) -> int | None: ...

    def provider_session(self) -> str | None: ...
    def save_provider_session(self, session_id: str) -> None: ...
    def ready(self) -> None: ...
    def emit(self, kind: str, data: dict[str, Any]) -> None: ...
    async def complete(self, status: TurnStatus, *, answer: str | None = None, usage_grace: float = 0) -> None: ...
    async def ask(self, kind: str, details: dict[str, Any]) -> dict[str, Any]: ...


class Agent(ABC):
    def __init__(self, worker: AgentHost, model: str | None):
        self.worker = worker
        self.model = model

    @staticmethod
    def prepare_state(state_dir: Path) -> None:
        """Set up optional provider storage before the agent starts."""

    @abstractmethod
    async def run(self) -> None:
        """Own the provider session until shutdown and signal when it is ready."""

    @abstractmethod
    async def send(self, text: str) -> None:
        """Accept one turn and report its eventual outcome through the host."""

    @abstractmethod
    async def interrupt(self) -> bool:
        """Request cancellation and return whether there was a turn to interrupt."""
