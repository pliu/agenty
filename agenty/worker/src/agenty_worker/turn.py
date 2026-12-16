"""One submission, shared by its delivery coroutine and provider callbacks."""

import asyncio
from dataclasses import dataclass, field
from typing import Literal

from .metrics import TurnMetrics

TurnStatus = Literal["completed", "failed", "interrupted", "cancelled"]


@dataclass
class Turn:
    id: int | None = None
    provider_id: str | None = None
    metrics: TurnMetrics = field(default_factory=TurnMetrics)
    completion: asyncio.Task[None] | None = None
    status: TurnStatus | None = None

    @property
    def active_id(self):
        # Keep the turn active in checkpoints until its terminal event is durable.
        return self.id if self.status is None else None
