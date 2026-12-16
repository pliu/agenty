"""Offline build check for CLI and SDK compatibility."""

import asyncio
from importlib.metadata import version
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from claude_agent_sdk import ClaudeAgentOptions, ClaudeSDKClient

from .agents.codex import CodexAgent


async def initialize_codex():
    # Initialization only exercises the RPC handshake, before any turns.
    agent = CodexAgent(None, None)
    async with asyncio.timeout(15):
        async with agent.rpc.connect("codex", "app-server"):
            await agent.initialize()


def main():
    with TemporaryDirectory(dir=Path.cwd()) as tmp:
        root = Path(tmp)
        os.environ.update(HOME=tmp, CODEX_HOME=str(root / "codex"))
        (root / "codex").mkdir()
        versions = {name: subprocess.check_output([name, "--version"], text=True, timeout=15).strip()
                    for name in ("claude", "codex")}
        versions["claude-agent-sdk"] = version("claude-agent-sdk")
        ClaudeSDKClient(ClaudeAgentOptions(permission_mode="default", include_partial_messages=True))
        help_text = subprocess.check_output(["claude", "--help"], text=True, timeout=15)
        for flag in ("--permission-mode", "--resume", "--output-format"):
            if flag not in help_text:
                raise RuntimeError(f"Claude CLI missing {flag}")
        asyncio.run(initialize_codex())
        print(json.dumps(versions))
        Path("cli-versions.json").write_text(json.dumps(versions) + "\n")


if __name__ == "__main__":
    main()
