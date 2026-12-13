"""One agent's lifecycle, turns and pending user input."""

import asyncio
from contextlib import suppress
import logging
import os
from uuid import uuid4

from .agents import PROVIDERS
from .events import EventStream
from .metrics import Reporter, TurnMetrics


class TurnConflict(Exception):
    pass


class AgentRejected(Exception):
    pass


class Worker:
    def __init__(self, provider, model, history, *, state_dir=None, one_shot=False, policy=None, run_id=""):
        self.provider = provider
        self.state_dir = state_dir
        self.one_shot = one_shot
        self.run_id = run_id
        self.metrics = TurnMetrics()
        self.reporter = Reporter(os.getenv("WORKER_METRICS_URL"), run_id, os.getenv("WORKER_POD_UID"))
        if policy is None:
            policy = "bypass" if one_shot else "ask"
        if policy not in {"ask", "bypass"}:
            raise ValueError("WORKER_POLICY must be ask or bypass")
        if policy == "bypass" and not one_shot:
            raise ValueError("Bypass requires one-shot mode")
        self.policy = policy
        self.finished = asyncio.Event()
        self.outcome = None
        self.idle_timer = None
        self.dispatch = None
        self.agent = PROVIDERS[provider](self, model)
        self.history = history
        self.state = "starting"
        self.turn_id = None
        self.stream = EventStream(history)
        self.pending = {}

    def provider_session(self):
        if self.state_dir is None:
            return None
        try:
            return (self.state_dir / "provider-session").read_text().strip() or None
        except FileNotFoundError:
            return None

    def save_provider_session(self, session_id):
        if self.state_dir is not None:
            temp = self.state_dir / "provider-session.tmp"
            temp.write_text(session_id)
            temp.replace(self.state_dir / "provider-session")

    def emit(self, kind, data):
        if self.turn_id is not None and "turn_id" not in data:
            data = {**data, "turn_id": self.turn_id}
        if kind == "text.delta" and data.get("text"):
            self.metrics.text()
        self.stream.publish(kind, data)

    def start_turn(self, text):
        turn_id = self.history.event_id + 1
        self.emit("turn.started", {"turn_id": turn_id, "run_id": self.run_id, "text": text})
        self.metrics = TurnMetrics()
        self.turn_id = turn_id
        self.state = "running"
        if self.idle_timer is not None:
            self.idle_timer.cancel()
        return turn_id

    def ready(self):
        self.state = "ready"
        self.emit("session.ready", {"provider": self.provider})
        if self.one_shot:
            self.idle_timer = asyncio.get_running_loop().call_later(90, self.finish, "idle")

    def finish(self, outcome):
        if self.idle_timer is not None:
            self.idle_timer.cancel()
        self.outcome = outcome
        self.state = "finished"
        self.finished.set()

    async def send_once(self, text):
        try:
            await self.agent.send(text)
        except Exception as exc:
            if self.finished.is_set():
                return
            if isinstance(exc, TimeoutError):
                self.metrics.errors.add("timeout")
            logging.exception("Agent rejected a message")
            self.complete({"status": "failed", "error": "Agent rejected the message"})

    def complete(self, result):
        if self.state == "running":
            for item, future in tuple(self.pending.values()):
                if item["turn_id"] == self.turn_id:
                    self.pending.pop(item["id"])
                    self.emit("input.resolved", {
                        "id": item["id"], "turn_id": self.turn_id, "status": "cancelled",
                    })
                    future.cancel()
            self.emit("turn.completed", result)
            if result.get("result"):
                self.metrics.text()
            self.reporter.submit(self.metrics.report(self.turn_id, result["status"]))
            self.turn_id = None
            if self.one_shot:
                self.finish(result["status"])
            else:
                self.state = "ready"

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
        self.complete({"status": "failed", "error": "The agent process stopped"})
        if self.outcome is None:
            self.finish("startup_failed" if starting else "interrupted")
        self.emit("agent.error", {"message": "The agent process stopped"})

    async def run(self):
        try:
            await self.agent.run()
            raise RuntimeError(f"{self.provider} session ended")
        except Exception:
            if self.outcome is not None:
                return
            logging.exception("Agent session failed")
            self.metrics.errors.add("process")
            self.fail_provider()

    async def submit(self, text, key=None):
        if self.one_shot and self.run_id:
            if key and key != self.run_id:
                raise TurnConflict("Run has changed")
            previous = self.history.turn_for_run(self.run_id)
            if previous:
                if key == self.run_id and text == previous["prompt"]:
                    return previous["id"]
                raise TurnConflict("Run already has a turn")
        if self.state != "ready":
            raise TurnConflict(f"Agent state is {self.state}")
        turn_id = self.start_turn(text)
        if self.one_shot:
            self.dispatch = asyncio.create_task(self.send_once(text))
            return turn_id
        try:
            await self.agent.send(text)
        except Exception as exc:
            if isinstance(exc, TimeoutError):
                self.metrics.errors.add("timeout")
            logging.exception("Agent rejected a message")
            if self.turn_id == turn_id:
                self.complete({"status": "failed", "error": "Agent rejected the message"})
            raise AgentRejected("Agent rejected the message")
        return turn_id

    async def interrupt(self):
        return self.state == "running" and await self.agent.interrupt()

    async def shutdown(self, task):
        task.cancel()
        if self.dispatch is not None:
            self.dispatch.cancel()
            await asyncio.gather(self.dispatch, return_exceptions=True)
        if self.idle_timer is not None:
            self.idle_timer.cancel()
        try:
            with suppress(asyncio.CancelledError):
                await task
        finally:
            if self.turn_id is not None and self.state == "running":
                self.reporter.submit(self.metrics.report(self.turn_id, "interrupted"))
            self.history.close()
            await self.reporter.close()
