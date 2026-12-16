import os
from pathlib import Path

from .base import Agent
from .rpc import JsonRPC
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
        self.usage_turn = None
        self.rpc = JsonRPC(self.notification, self.handle_request)
        self.turn_id = None
        self.started_ids = set()
        self.streamed_message_ids = set()
        self.final_answer = None
        self.unphased_answer = None

    async def initialize(self):
        await self.rpc.call("initialize", {
            "clientInfo": {"name": "agenty_worker", "version": "0.1.0"},
            "capabilities": {"experimentalApi": True},
        })
        await self.rpc.write({"method": "initialized"})

    async def run(self):
        async with self.rpc.connect("codex", "app-server") as reader:
            await self.initialize()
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
            response = await self.rpc.call(method, params)
            self.thread_id = response["thread"]["id"]
            self.model = response.get("model")
            self.worker.ready()
            await reader

    def current_event(self, method, params):
        if self.thread_id and params.get("threadId", self.thread_id) != self.thread_id:
            return False
        if method == "turn/started":
            return (self.turn_id is None and self.worker.turn_id is not None
                    and params["turn"]["id"] not in self.started_ids)
        if method == "turn/completed":
            return bool(self.turn_id and params["turn"]["id"] == self.turn_id)
        if method == "thread/tokenUsage/updated":
            return isinstance(params.get("turnId"), str) and params["turnId"] in self.started_ids
        if method and method.startswith("item/") and not self.turn_id:
            return False
        return params.get("turnId", self.turn_id) == self.turn_id

    async def notification(self, method, params):
        if not isinstance(method, str) or not isinstance(params, dict):
            if method in ("turn/started", "turn/completed"):
                raise ValueError("Invalid provider turn")
            return
        if method in ("turn/started", "turn/completed"):
            turn = params.get("turn")
            if not isinstance(turn, dict) or not isinstance(turn.get("id"), str) or not turn["id"]:
                raise ValueError("Missing provider turn identity")
        if not self.current_event(method, params):
            return
        metrics = self.worker.metrics
        if method == "turn/started":
            metrics.model = self.model or "unknown"
            metrics.usage_partial = self.usage.uncertain
            self.usage = CodexUsage(self.usage)
            self.usage_turn = self.turn_id = params["turn"]["id"]
            self.started_ids.add(self.turn_id)
            self.worker.save_provider_session(self.thread_id)
        elif method == "model/rerouted" and params.get("turnId") == self.turn_id and isinstance(params.get("toModel"), str):
            metrics.model = params["toModel"]
        elif method == "thread/tokenUsage/updated":
            grace = self.worker.turn_id is None and not metrics.finalized
            if params["turnId"] == self.turn_id or (grace and params["turnId"] == self.usage_turn):
                self.usage.update(params.get("tokenUsage"), metrics)
            elif self.turn_id:
                # A stale delta could otherwise be billed to the new model.
                metrics.usage_partial = True
                if not self.usage.observed:
                    self.usage.previous = None
            else:
                self.usage.previous = None
                self.usage.uncertain = True
        elif method == "turn/completed":
            if params["turn"].get("status") not in ("completed", "interrupted", "cancelled", "failed"):
                raise ValueError("Invalid provider turn outcome")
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
            await self.worker.complete(turn["status"], answer=answer, usage_grace=0.25)
        elif method == "serverRequest/resolved":
            if isinstance(params.get("requestId"), (str, int)):
                self.rpc.cancel_request(params["requestId"])
        elif method == "item/agentMessage/delta":
            if not isinstance(params.get("itemId"), str) or not isinstance(params.get("delta"), str):
                return
            self.streamed_message_ids.add(params["itemId"])
            self.worker.emit("text.delta", {"text": params["delta"]})
        elif method in {"item/started", "item/completed"}:
            item = params.get("item")
            if not isinstance(item, dict) or not all(isinstance(item.get(k), str) for k in ("type", "id")):
                return
            if item["type"] in {"commandExecution", "fileChange", "mcpToolCall", "dynamicToolCall",
                                "webSearch", "collabAgentToolCall", "imageView", "imageGeneration"}:
                if method == "item/started":
                    metrics.tool_start(item["id"], item["type"])
                else:
                    failed = item.get("status") in ("failed", "declined") or bool(item.get("exitCode"))
                    metrics.tool_end(item["id"], "failed" if failed else "completed")
            if item["type"] == "userMessage":
                return
            if item["type"] != "agentMessage":
                self.worker.emit("tool", {"status": method.split("/")[1], "item": item})
            elif method == "item/completed" and isinstance(item.get("text"), str):
                phase = item.get("phase")
                if phase == "final_answer":
                    self.final_answer = item["text"]
                elif phase is None:
                    self.unphased_answer = item["text"]
                if item["id"] not in self.streamed_message_ids:
                    self.worker.emit("text.delta", {"text": item["text"]})
        elif method == "error":
            metrics.errors.add(codex_error(params.get("error")))
            self.worker.emit("agent.error", {"message": "Provider reported an error"})

    async def handle_request(self, request_id, method, params):
        try:
            if not self.turn_id or params.get("threadId", self.thread_id) != self.thread_id or params.get("turnId", self.turn_id) != self.turn_id:
                await self.rpc.write({"id": request_id, "error": {"code": -32602, "message": "Inactive turn"}})
                return
            if method in {"item/commandExecution/requestApproval", "item/fileChange/requestApproval"}:
                reply = await self.worker.ask("approval", {"tool": method.split("/")[1], "input": params})
                result = {"decision": "accept" if reply["allow"] else "decline"}
            elif method == "item/permissions/requestApproval":
                reply = await self.worker.ask("approval", {"tool": "permissions", "input": params})
                result = {"permissions": params["permissions"] if reply["allow"] else {}, "scope": "turn"}
            elif method == "item/tool/requestUserInput":
                questions = params.get("questions")
                if not isinstance(questions, list) or not questions or any(
                    not isinstance(q, dict) or not isinstance(q.get("id"), str) for q in questions
                ):
                    await self.rpc.write({"id": request_id, "error": {"code": -32602, "message": "Invalid questions"}})
                    return
                reply = await self.worker.ask("question", {"questions": questions})
                result = {"answers": {key: {"answers": values} for key, values in reply["answers"].items()}}
            else:
                await self.rpc.write({"id": request_id, "error": {"code": -32601, "message": "Unsupported worker request"}})
                return
            await self.rpc.write({"id": request_id, "result": result})
        except (BrokenPipeError, ConnectionResetError):
            # The reader reports a closed connection to the worker.
            pass

    async def send(self, text):
        local_id = self.worker.turn_id
        try:
            reply = await self.rpc.call("turn/start", {
                "threadId": self.thread_id, "input": [{"type": "text", "text": text}],
            })
        except TimeoutError:
            # A notification can establish acceptance before the RPC reply.
            if self.worker.turn_id == local_id and self.turn_id is None:
                self.worker.metrics.errors.add("timeout")
                await self.worker.fail_provider()
                raise
            return
        except OSError:
            if self.worker.turn_id == local_id:
                await self.worker.fail_provider()
            raise

        # A fast turn can already be complete when this coroutine resumes.
        if self.worker.turn_id != local_id:
            return
        turn = reply.get("turn") if isinstance(reply, dict) else None
        remote_id = turn.get("id") if isinstance(turn, dict) else None
        if isinstance(remote_id, str) and remote_id:
            # Validate a reply against an earlier notification, or use it as
            # the first acknowledgement. Replayed IDs cannot start a turn.
            await self.notification("turn/started", {"turn": turn})
            if self.turn_id == remote_id:
                return
        await self.worker.fail_provider()
        raise ConnectionError("Invalid Codex turn identity")

    async def interrupt(self):
        if not self.turn_id:
            return False
        reply = await self.rpc.call("turn/interrupt", {"threadId": self.thread_id, "turnId": self.turn_id})
        if not isinstance(reply, dict):
            raise ConnectionError("Invalid Codex interrupt response")
        return True
