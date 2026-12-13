import asyncio
import json
import os
from pathlib import Path

from .base import Agent
from .usage import CodexUsage, codex_error


class CodexAgent(Agent):
    @staticmethod
    def prepare_state(state_dir: Path) -> None:
        home = Path(os.environ["CODEX_HOME"])
        sessions = state_dir / "codex-sessions"
        sessions.mkdir(mode=0o700, exist_ok=True)
        link = home / "sessions"
        if not link.is_symlink() or link.resolve() != sessions.resolve():
            link.symlink_to(sessions, target_is_directory=True)

    def __init__(self, worker, model):
        super().__init__(worker, model)
        self.thread_id = None
        self.usage = CodexUsage()
        self.next_id = 0
        self.calls = {}
        self.requests = {}
        self.turn_id = None
        self.turns_started = 0
        self.streamed_message_ids = set()
        self.final_answer = None
        self.unphased_answer = None

    async def run(self):
        self.process = await asyncio.create_subprocess_exec(
            "codex", "app-server", stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE, limit=8 * 1024 * 1024,
        )
        reader = asyncio.create_task(self.read_events())
        try:
            await self.call("initialize", {
                "clientInfo": {"name": "agenty_worker", "version": "0.1.0"},
                "capabilities": {"experimentalApi": True},
            })
            await self.write({"method": "initialized"})
            params = {
                "cwd": os.getcwd(),
                "sandbox": "danger-full-access" if self.worker.policy == "bypass" else "workspace-write",
                "approvalPolicy": "never" if self.worker.policy == "bypass" else "on-request",
            }
            if self.model:
                params["model"] = self.model
            previous = self.worker.provider_session()
            if previous:
                params["threadId"] = previous
            method = "thread/resume" if previous else "thread/start"
            response = await self.call(method, params)
            self.thread_id = response["thread"]["id"]
            self.model = response.get("model")
            self.worker.ready()
            await reader
        finally:
            reader.cancel()
            requests = list(self.requests.values())
            for task in requests:
                task.cancel()
            await asyncio.gather(reader, *requests, return_exceptions=True)
            if self.process.returncode is None:
                self.process.terminate()
                try:
                    await asyncio.wait_for(self.process.wait(), timeout=5)
                except TimeoutError:
                    self.process.kill()
                    await self.process.wait()

    async def write(self, message):
        self.process.stdin.write(json.dumps(message).encode() + b"\n")
        await self.process.stdin.drain()

    async def call(self, method, params):
        self.next_id += 1
        request_id = self.next_id
        future = asyncio.get_running_loop().create_future()
        self.calls[request_id] = future
        try:
            await self.write({"id": request_id, "method": method, "params": params})
            return await asyncio.wait_for(future, timeout=30)
        finally:
            self.calls.pop(request_id, None)

    async def read_events(self):
        try:
            async for line in self.process.stdout:
                message = json.loads(line)
                method = message.get("method")
                params = message.get("params", {})
                request_id = message.get("id")
                if method is not None and request_id is not None:
                    task = asyncio.create_task(self.handle_request(request_id, method, params))
                    self.requests[request_id] = task
                elif request_id is not None:
                    future = self.calls.get(request_id)
                    if future and not future.done():
                        if "error" in message:
                            future.set_exception(RuntimeError(message["error"]["message"]))
                        else:
                            future.set_result(message.get("result"))
                else:
                    self.notification(method, params)
        finally:
            for future in self.calls.values():
                if not future.done():
                    future.set_exception(RuntimeError("Codex connection closed"))

    def notification(self, method, params):
        if self.thread_id and params.get("threadId", self.thread_id) != self.thread_id:
            return
        metrics = self.worker.metrics
        if method == "turn/started":
            metrics.model = self.model or "unknown"
            self.turns_started += 1
            self.turn_id = params["turn"]["id"]
            self.worker.save_provider_session(self.thread_id)
        elif method == "model/rerouted" and params["turnId"] == self.turn_id:
            metrics.model = params["toModel"]
        elif method == "thread/tokenUsage/updated":
            active = self.turn_id and params.get("turnId") == self.turn_id
            self.usage.update(params.get("tokenUsage"), metrics if active else None)
        elif method == "turn/completed":
            if params["turn"].get("error"):
                metrics.errors.add(codex_error(params["turn"]["error"]))
            self.turn_id = None
            self.streamed_message_ids.clear()
            turn = params["turn"]
            answer = self.final_answer
            if answer is None and turn["status"] == "completed":
                answer = self.unphased_answer
            self.final_answer = None
            self.unphased_answer = None
            self.worker.save_provider_session(self.thread_id)
            self.worker.complete({"status": turn["status"], "error": turn.get("error"), "result": answer or ""})
        elif method == "serverRequest/resolved":
            task = self.requests.get(params["requestId"])
            if task:
                task.cancel()
        elif method == "item/agentMessage/delta":
            self.streamed_message_ids.add(params["itemId"])
            self.worker.emit("text.delta", {"text": params["delta"]})
        elif method in {"item/started", "item/completed"}:
            item = params["item"]
            if item["type"] in {"commandExecution", "fileChange", "mcpToolCall", "dynamicToolCall",
                                "webSearch", "collabAgentToolCall", "imageView", "imageGeneration"}:
                if method == "item/started":
                    metrics.tool_start(item["id"], item["type"])
                else:
                    failed = item.get("status") in {"failed", "declined"} or bool(item.get("exitCode"))
                    metrics.tool_end(item["id"], "failed" if failed else "completed")
            if item["type"] == "userMessage":
                return
            if item["type"] != "agentMessage":
                self.worker.emit("tool", {"status": method.split("/")[1], "item": item})
            elif method == "item/completed":
                phase = item.get("phase")
                if phase == "final_answer":
                    self.final_answer = item["text"]
                elif phase is None:
                    self.unphased_answer = item["text"]
                if item["id"] not in self.streamed_message_ids:
                    self.worker.emit("text.delta", {"text": item["text"]})
        elif method == "error":
            metrics.errors.add(codex_error(params.get("error")))
            self.worker.emit("agent.error", {"message": params.get("error", {}).get("message")})

    async def handle_request(self, request_id, method, params):
        try:
            if method in {"item/commandExecution/requestApproval", "item/fileChange/requestApproval"}:
                reply = await self.worker.ask("approval", {"tool": method.split("/")[1], "input": params})
                result = {"decision": "accept" if reply["allow"] else "decline"}
            elif method == "item/permissions/requestApproval":
                reply = await self.worker.ask("approval", {"tool": "permissions", "input": params})
                result = {"permissions": params["permissions"] if reply["allow"] else {}, "scope": "turn"}
            elif method == "item/tool/requestUserInput":
                reply = await self.worker.ask("question", {"questions": params["questions"]})
                result = {"answers": {key: {"answers": values} for key, values in reply["answers"].items()}}
            else:
                await self.write({"id": request_id, "error": {"code": -32601, "message": "Unsupported worker request"}})
                return
            await self.write({"id": request_id, "result": result})
        except (BrokenPipeError, ConnectionResetError):
            # The reader reports a closed connection to the worker.
            pass
        finally:
            self.requests.pop(request_id, None)

    async def send(self, text):
        before = self.turns_started
        try:
            await self.call("turn/start", {"threadId": self.thread_id, "input": [{"type": "text", "text": text}]})
        except TimeoutError:
            # A turn/started notification can precede the RPC response. An
            # acknowledged turn is still running or has already completed.
            if self.turns_started == before:
                raise

    async def interrupt(self):
        if not self.turn_id:
            return False
        await self.call("turn/interrupt", {"threadId": self.thread_id, "turnId": self.turn_id})
        return True
