from .base import Agent
from .claude import ClaudeAgent
from .codex import CodexAgent

PROVIDERS: dict[str, type[Agent]] = {
    "claude": ClaudeAgent,
    "codex": CodexAgent,
}
