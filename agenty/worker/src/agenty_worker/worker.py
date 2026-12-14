"""One agent's lifecycle, turns and pending user input."""

import asyncio
from contextlib import suppress
import logging
from uuid import uuid4

from .agents import PROVIDERS
from .agents.base import TurnStatus
from .supervisor import Supervisor
from .events import EventStream
from .metrics import Reporter, TurnMetrics, TurnReports


class TurnConflict(Exception):
    pass


class WorkerUnavailable(TurnConflict):
    pass


class AgentRejected(Exception):
    def __init__(self, turn_id, status):
        super().__init__(f"Turn {turn_id} {status}")
        self.turn_id = turn_id
        self.status = status


class Worker:
    def __init__(self, provider, model, history, *, state_dir=None, one_shot=False, policy=None, run_id="", reporter=None):
        self.provider = provider
        self.state_dir = state_dir
        self.one_shot = one_shot
        self.run_id = run_id
        self.metrics = TurnMetrics()
        self.reporter = reporter or Reporter(None, run_id, None)
        if policy is None:
            policy = "bypass" if one_shot else "ask"
        if policy not in {"ask", "bypass"}:
            raise ValueError("WORKER_POLICY must be ask or bypass")
        if policy == "bypass" and not one_shot:
            raise ValueError("Bypass requires one-shot mode")
        self.policy = policy
        self.supervisor = Supervisor()
        self.finished = self.supervisor.finished
        self.dispatch = None
        self.reports = TurnReports(lambda report: self.reporter.submit(report), history.last_turn_id())
        self.agent = PROVIDERS[provider](self, model)
        self.history = history
        history.on_failure = self.supervisor.storage_failed
        self.last_admitted = 0
        self.turn_id = None
        self.stream = EventStream(history)
        self.pending = {}

    @property
    def outcome(self):
        return self.supervisor.outcome

    @property
    def state(self):
        if self.finished.is_set():
            return "finished"
        if not self.supervisor.online:
            return "starting"
        return "running" if self.turn_id is not None else "ready"

    def provider_session(self):
        if self.state_dir is None:
            return None
        try:
            return (self.state_dir / "provider-session").read_text().strip() or None
        except FileNotFoundError:
            return None

    def save_provider_session(self, session_id):
        if self.state_dir is not None and isinstance(session_id, str) and session_id.strip():
            temp = self.state_dir / "provider-session.tmp"
            temp.write_text(session_id)
            temp.replace(self.state_dir / "provider-session")

    def emit(self, kind, data):
        if self.turn_id is not None and "turn_id" not in data:
            data = {**data, "turn_id": self.turn_id}
        if kind == "text.delta" and data.get("text"):
            self.metrics.text()
        self.stream.publish(kind, data)

    def start_turn(self, text, key=None):
        turn_id = self.history.event_id + 1
        self.stream.publish("turn.started", {"turn_id": turn_id, "run_id": self.run_id, "text": text},
                            request_key=key)
        self.metrics = TurnMetrics()
        self.last_admitted = self.turn_id = turn_id
        self.supervisor.admitted()
        return turn_id

    def ready(self):
        self.emit("session.ready", {"provider": self.provider})
        self.supervisor.ready(self.one_shot)

    async def _deliver(self, turn_id, text):
        """Handle provider failures once, regardless of how admission was acknowledged."""
        try:
            await self.agent.send(text)
        except Exception as exc:
            logging.exception("Agent rejected a message")
            if self.turn_id == turn_id:
                if isinstance(exc, TimeoutError):
                    self.metrics.errors.add("timeout")
                self.complete("failed")
            # A terminal event can win the race with the send response.
            if not self.one_shot:
                receipt = self.history.turn(turn_id)
                if not receipt or receipt["status"] != "completed":
                    raise AgentRejected(turn_id, receipt["status"] if receipt else "failed") from exc

    def complete(self, status: TurnStatus, *, answer: str | None = None, usage_grace: float = 0):
        if self.state == "running":
            for item, future in tuple(self.pending.values()):
                if item["turn_id"] == self.turn_id:
                    self.pending.pop(item["id"])
                    future.cancel()
                    self.emit("input.resolved", {
                        "id": item["id"], "turn_id": self.turn_id, "status": "cancelled",
                    })
            # Only a successful answer is public. Error payloads may include
            # provider details and must never replace a streamed partial reply.
            result = {"status": status, "result": answer if status == "completed" else None}
            if status == "failed":
                result["failure"] = self.metrics.failure_category()
            self.emit("turn.completed", result)
            if result["result"]:
                self.metrics.text()
            self.reports.finish(self.metrics, self.turn_id, status, usage_grace)
            self.turn_id = None
            if self.one_shot:
                self.supervisor.finish(status)

    async def ask(self, kind, details):
        if self.policy == "bypass":
            return {"allow": False} if kind == "approval" else {"answers": {}}
        request_id = str(uuid4())
        item = {"id": request_id, "kind": kind, "turn_id": self.turn_id, **details}
        future = asyncio.get_running_loop().create_future()
        self.emit("input.requested", item)
        self.pending[request_id] = (item, future)
        self.metrics.waiting(True)
        try:
            return await future
        finally:
            if self.pending.pop(request_id, None) is not None:
                self.metrics.waiting(bool(self.pending))
                self.emit("input.resolved", {"id": request_id, "turn_id": item["turn_id"], "status": "cancelled"})

    def answer_request(self, item, future, response):
        self.emit("input.resolved", {
            "id": item["id"], "turn_id": item["turn_id"], "status": "answered", "response": response,
        })
        self.pending.pop(item["id"])
        self.metrics.waiting(bool(self.pending))
        future.set_result(response)

    def fail_provider(self):
        """Retire this process when the provider connection cannot be reused."""
        if self.outcome is not None:
            return
        starting = self.state == "starting"
        try:
            self.complete("failed")
            self.emit("agent.error", {"message": "The agent process stopped"})
        except Exception:
            logging.exception("Could not persist provider failure")
        finally:
            if self.outcome is None:
                self.supervisor.finish("startup_failed" if starting else "interrupted")

    async def run(self):
        def failed():
            self.metrics.errors.add("process")
            self.fail_provider()

        await self.supervisor.supervise(self.agent, failed)

    async def submit(self, text, key=None, *, expected_run=None):
        if not self.one_shot and key:
            previous = self.history.turn_for_key(key)
            if previous:
                if previous["prompt"] != text:
                    raise TurnConflict("Idempotency key reused with different text")
                if previous["status"] in {"failed", "interrupted", "cancelled"}:
                    raise AgentRejected(previous["id"], previous["status"])
                return previous["id"]
        if expected_run is not None and expected_run != self.run_id:
            raise TurnConflict("Run has changed")
        if self.one_shot and self.run_id:
            if key and key != self.run_id:
                raise TurnConflict("Run has changed")
            previous = self.history.turn_for_run(self.run_id)
            if previous:
                if key == self.run_id and text == previous["prompt"]:
                    return previous["id"]
                raise TurnConflict("Run already has a turn")
        if self.state != "ready":
            raise WorkerUnavailable(f"Agent state is {self.state}")
        turn_id = self.start_turn(text, None if self.one_shot else key or None)
        if self.one_shot:
            self.dispatch = asyncio.create_task(self._deliver(turn_id, text))
        else:
            await self._deliver(turn_id, text)
        return turn_id

    async def interrupt(self, run_id, turn_id):
        if run_id != self.run_id or type(turn_id) is not int or turn_id != self.turn_id:
            return False
        if self.state != "running":
            return False
        try:
            return await self.agent.interrupt()
        except (TimeoutError, ConnectionError) as exc:
            if self.turn_id == turn_id:
                self.metrics.errors.add("timeout" if isinstance(exc, TimeoutError) else "transport")
                self.fail_provider()
            raise WorkerUnavailable("Provider did not acknowledge the interrupt") from exc

    async def shutdown(self, task):
        task.cancel()
        if self.dispatch is not None:
            self.dispatch.cancel()
            await asyncio.gather(self.dispatch, return_exceptions=True)
        try:
            with suppress(asyncio.CancelledError):
                await task
        finally:
            try:
                if self.turn_id is not None:
                    self.metrics.usage_partial = True
                    self.reports.finish(self.metrics, self.turn_id, "interrupted")
                self.reports.flush()
            finally:
                try:
                    self.history.close()
                finally:
                    await self.reporter.close()
