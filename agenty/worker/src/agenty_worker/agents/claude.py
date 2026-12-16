from dataclasses import asdict
import os
import asyncio
from pathlib import Path
from shutil import which

from .base import Agent
from .usage import ClaudeUsage


class ClaudeAgent(Agent):
    @staticmethod
    def prepare_state(state_dir: Path) -> None:
        config = state_dir / "claude"
        config.mkdir(mode=0o700, exist_ok=True)
        os.environ["CLAUDE_CONFIG_DIR"] = str(config)

    async def run(self):
        from claude_agent_sdk import CLIConnectionError, CLINotFoundError

        try:
            await self._session()
        except CLINotFoundError:
            raise
        except CLIConnectionError as exc:
            raise ConnectionError("Claude connection lost") from exc

    async def _session(self):
        from claude_agent_sdk import (
            AssistantMessage, ClaudeAgentOptions, ClaudeSDKClient, ResultMessage,
            SystemMessage, ToolResultBlock, ToolUseBlock, UserMessage,
        )
        from claude_agent_sdk.types import StreamEvent

        previous = self.worker.provider_session()
        usage = ClaudeUsage(bool(previous))
        async with ClaudeSDKClient(ClaudeAgentOptions(
            cli_path=which("claude"),
            cwd=os.getcwd(),
            model=self.model,
            permission_mode="bypassPermissions" if self.worker.policy == "bypass" else "default",
            resume=previous,
            include_partial_messages=True,
            can_use_tool=None if self.worker.policy == "bypass" else self.approve_tool,
        )) as client:
            self.client = client
            self.worker.ready()
            async for message in client.receive_messages():
                if isinstance(message, StreamEvent):
                    delta = message.event.get("delta", {})
                    if delta.get("type") == "text_delta":
                        self.worker.emit("text.delta", {"text": delta["text"]})
                elif isinstance(message, SystemMessage) and message.subtype == "init":
                    if session_id := message.data.get("session_id"):
                        self.worker.save_provider_session(session_id)
                elif isinstance(message, (AssistantMessage, UserMessage)) and isinstance(message.content, list):
                    if isinstance(message, AssistantMessage):
                        usage.assistant(self.worker.metrics, message)
                    for block in message.content:
                        if isinstance(block, ToolUseBlock):
                            self.worker.metrics.tool_start(block.id, block.name)
                        elif isinstance(block, ToolResultBlock):
                            self.worker.metrics.tool_end(block.tool_use_id, "failed" if block.is_error else "completed")
                        if isinstance(block, (ToolUseBlock, ToolResultBlock)):
                            self.worker.emit("tool", {"type": type(block).__name__, "item": asdict(block)})
                elif isinstance(message, ResultMessage):
                    usage.result(self.worker.metrics, message)
                    self.worker.save_provider_session(getattr(message, "session_id", None))
                    status = "failed" if message.is_error else "completed"
                    if getattr(message, "terminal_reason", None) in {"interrupted", "aborted_streaming", "aborted_tools"}:
                        status = "interrupted"
                    await self.worker.complete(status, answer=message.result if status == "completed" else None)

    async def approve_tool(self, tool, inputs, _context):
        from claude_agent_sdk.types import PermissionResultAllow, PermissionResultDeny

        if tool == "AskUserQuestion":
            questions = [{**item, "id": item["question"]} for item in inputs["questions"]]
            reply = await self.worker.ask("question", {"questions": questions})
            answers = {key: ", ".join(values) for key, values in reply["answers"].items()}
            if not answers:
                return PermissionResultDeny(message="No answer provided. Ask for clarification in your final response.")
            return PermissionResultAllow(updated_input={**inputs, "answers": answers})

        reply = await self.worker.ask("approval", {"tool": tool, "input": inputs})
        if reply["allow"]:
            return PermissionResultAllow(updated_input=inputs)
        return PermissionResultDeny(message="User declined the tool request")

    async def send(self, text):
        try:
            async with asyncio.timeout(30):
                await self.client.query(text)
        except TimeoutError:
            self.worker.metrics.errors.add("timeout")
            await self.worker.fail_provider()
            raise

    async def interrupt(self):
        from claude_agent_sdk import ClaudeSDKError

        try:
            async with asyncio.timeout(30):
                await self.client.interrupt()
        except Exception as exc:
            # The SDK can raise a plain Exception for control channel failures.
            if type(exc) is not Exception and not isinstance(exc, ClaudeSDKError):
                raise
            raise ConnectionError("Claude interrupt was not acknowledged") from exc
        return True
