from dataclasses import asdict
import os
from shutil import which

from .base import Agent


class ClaudeAgent(Agent):
    async def run(self):
        from claude_agent_sdk import (
            AssistantMessage, ClaudeAgentOptions, ClaudeSDKClient, ResultMessage,
            ToolResultBlock, ToolUseBlock, UserMessage,
        )
        from claude_agent_sdk.types import StreamEvent

        async with ClaudeSDKClient(ClaudeAgentOptions(
            cli_path=which("claude"),
            cwd=os.getcwd(),
            model=self.model,
            permission_mode="default",
            include_partial_messages=True,
            can_use_tool=self.approve_tool,
        )) as client:
            self.client = client
            self.worker.ready()
            async for message in client.receive_messages():
                if isinstance(message, StreamEvent):
                    delta = message.event.get("delta", {})
                    if delta.get("type") == "text_delta":
                        self.worker.emit("text.delta", {"text": delta["text"]})
                elif isinstance(message, (AssistantMessage, UserMessage)) and isinstance(message.content, list):
                    for block in message.content:
                        if isinstance(block, (ToolUseBlock, ToolResultBlock)):
                            self.worker.emit("tool", {"type": type(block).__name__, "item": asdict(block)})
                elif isinstance(message, ResultMessage):
                    status = "failed" if message.is_error else "completed"
                    if getattr(message, "terminal_reason", None) == "interrupted":
                        status = "interrupted"
                    self.worker.complete({"status": status, "result": message.result, "reason": message.subtype})

    async def approve_tool(self, tool, inputs, _context):
        from claude_agent_sdk.types import PermissionResultAllow, PermissionResultDeny

        if tool == "AskUserQuestion":
            questions = [{**item, "id": item["question"]} for item in inputs["questions"]]
            reply = await self.worker.ask("question", {"questions": questions})
            answers = {key: ", ".join(values) for key, values in reply["answers"].items()}
            return PermissionResultAllow(updated_input={**inputs, "answers": answers})

        reply = await self.worker.ask("approval", {"tool": tool, "input": inputs})
        if reply["allow"]:
            return PermissionResultAllow(updated_input=inputs)
        return PermissionResultDeny(message="User declined the tool request")

    async def send(self, text):
        await self.client.query(text)

    async def interrupt(self):
        await self.client.interrupt()
        return True
