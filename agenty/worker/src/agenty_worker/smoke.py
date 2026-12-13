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
from .history import History
from .worker import Worker


async def initialize_codex(root):
    worker = Worker("codex", None, History(root / "smoke.sqlite3"))
    agent = worker.agent
    if not isinstance(agent, CodexAgent):
        raise RuntimeError("Codex adapter missing")
    agent.process = await asyncio.create_subprocess_exec(
        "codex", "app-server", stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
    )
    reader = asyncio.create_task(agent.read_events())
    try:
        async with asyncio.timeout(15):
            await agent.initialize()
    finally:
        reader.cancel()
        await asyncio.gather(reader, return_exceptions=True)
        if agent.process.returncode is None:
            agent.process.kill()
        await agent.process.wait()
        worker.history.close()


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
        asyncio.run(initialize_codex(root))
        print(json.dumps(versions))
        Path("cli-versions.json").write_text(json.dumps(versions) + "\n")


if __name__ == "__main__":
    main()
