"""One agent's lifecycle, turns and pending user input."""

import asyncio
from contextlib import suppress
import logging

from .agents import PROVIDERS
from .agents.base import ProviderRefused
from .events import EventStream
from .inputs import Inputs
from .history import HistoryUnavailable, TurnConflict, WorkerChanged
from .metrics import Reporter, TurnReports
from .supervisor import Supervisor
from .turn import Turn, TurnStatus


class RunChanged(TurnConflict):
    code = "run_changed"


class WorkerUnavailable(TurnConflict):
    code = "worker_unavailable"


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
        self.turn = Turn()
        self.reporter = reporter or Reporter(None, run_id, None)
        self._lock = asyncio.Lock()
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
        self.reports = TurnReports(lambda report: self.reporter.submit(report))
        self.agent = PROVIDERS[provider](self, model)
        self.history = history
        self.stream = EventStream()
        self._inputs = Inputs(self.emit)

    @property
    def turn_id(self):
        return self.turn.active_id

    @property
    def last_admitted(self):
        return self.turn.id or 0

    @property
    def metrics(self):
        return self.turn.metrics

    def health(self):
        return self.state, self.supervisor.online or self.outcome in {"completed", "failed", "idle"}

    def snapshot(self):
        return {
            "through_event_id": self.stream.cursor,
            "last_admitted": self.last_admitted,
            "turn_id": self.turn_id,
            "requests": [dict(item, status="pending") for item in self.pending_requests()],
        }

    def subscribe(self, cursor):
        return self.stream.subscribe(cursor)

    def disconnect(self, queue):
        self.stream.disconnect(queue)

    def disconnect_all(self):
        self.stream.close()

    async def wait_finished(self):
        await self.finished.wait()

    def pending_requests(self):
        return self._inputs.requests()

    def answer_request(self, request_id, body):
        self._inputs.answer(request_id, body)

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
        self.stream.publish(kind, data)

    async def admit(self, text, key=None, expected_run=None):
        stale = expected_run is not None and expected_run != self.run_id
        if self.one_shot and self.run_id:
            if key and key != self.run_id:
                raise RunChanged("Run has changed")
            key = self.run_id
        async with self._lock:
            lookup = stale or self.state != "ready"
            if not lookup:
                self.supervisor.cancel_idle()
            try:
                receipt = await self.history.admit(self.run_id, text, key, lookup)
                return self._accept(receipt, text, stale, lookup)
            except HistoryUnavailable as exc:
                if not lookup or isinstance(exc, WorkerChanged):
                    self.supervisor.storage_failed()
                raise
            finally:
                if self.one_shot and not lookup and self.state == "ready":
                    self.supervisor.ready(True)

    def _accept(self, receipt, text, stale, lookup):
        tid = receipt["turn_id"]
        if not tid:
            if stale:
                raise RunChanged("Run has changed")
            raise WorkerUnavailable(f"Agent state is {self.state}")
        if not receipt["dispatch"]:
            if receipt["status"] == "running" and self.last_admitted != tid:
                raise WorkerUnavailable("Worker did not accept this turn")
            if not self.one_shot and receipt["status"] in {"failed", "interrupted", "cancelled"}:
                raise AgentRejected(tid, receipt["status"])
            return tid, False
        if lookup or self.state != "ready":
            raise WorkerUnavailable("Worker stopped during admission")
        self.reports.flush()
        if receipt.get("interrupted"):
            self.reporter.delivery_gap = True
        self.turn = Turn(tid)
        self.emit("turn.started", {"run_id": self.run_id, "text": text})
        return tid, True

    def ready(self):
        self.emit("session.ready", {"provider": self.provider})
        self.supervisor.ready(self.one_shot)

    async def _deliver(self, turn: Turn, text):
        try:
            await self.agent.send(text)
        except (HistoryUnavailable, TurnConflict):
            raise
        except Exception as exc:
            # An older send may still be settling after the next turn starts.
            if turn.completion is not None:
                await asyncio.shield(turn.completion)
            elif self.turn is turn:
                logging.exception("Agent rejected a message")
                if isinstance(exc, OSError):
                    turn.metrics.errors.add("timeout" if isinstance(exc, TimeoutError) else "transport")
                    await self.fail_provider()
                else:
                    await self.complete("failed")
            if not self.one_shot and turn.status != "completed":
                raise AgentRejected(turn.id, turn.status or "failed") from exc

    async def complete(self, status: TurnStatus, *, answer: str | None = None, usage_grace: float = 0):
        turn = self.turn
        if turn.active_id is None:
            return
        # The first outcome wins. Cancelling a provider task must not cancel
        # its bounded history write or let shutdown replace a completed answer.
        if turn.completion is None:
            self._inputs.cancel_turn(turn.id)
            turn.completion = asyncio.create_task(self._persist(turn, status, answer, usage_grace))
        await asyncio.shield(turn.completion)

    async def _persist(self, turn, status, answer, usage_grace):
        if isinstance(answer, str):
            answer = answer.replace("\x00", "\ufffd")
        result = {"status": status, "result": answer if status == "completed" else None}
        if status == "failed":
            result["failure"] = turn.metrics.failure_category()
        try:
            await self.history.finish(self.run_id, turn.id, result)
        except (HistoryUnavailable, TurnConflict):
            self.supervisor.storage_failed()
            raise
        self.emit("turn.completed", result)
        turn.status = status
        self.reports.finish(turn.metrics, turn.id, status, usage_grace)
        if self.one_shot:
            self.supervisor.finish(status)

    async def ask(self, kind, details):
        if self.policy == "bypass":
            return {"allow": False} if kind == "approval" else {"answers": {}}
        return await self._inputs.ask(self.turn_id, kind, details)

    async def fail_provider(self, *, transient=False):
        """Retire this process when the provider connection cannot be reused."""
        if self.outcome is not None:
            return
        starting = self.state == "starting"
        try:
            await self.complete("failed")
            self.emit("agent.error", {"message": "The agent process stopped"})
        except Exception:
            logging.exception("Could not persist provider failure")
        finally:
            if self.outcome is None:
                self.supervisor.finish("startup_failed" if starting and not transient else "interrupted")

    async def run(self):
        async def failed(error):
            self.metrics.errors.add("process")
            await self.fail_provider(transient=isinstance(error, (TimeoutError, ConnectionError, EOFError)))

        await self.supervisor.supervise(self.agent, failed)

    async def submit(self, text, key=None, *, expected_run=None):
        turn_id, dispatch = await self.admit(text, key, expected_run)
        if not dispatch:
            return turn_id
        if self.one_shot:
            self.dispatch = asyncio.create_task(self._deliver(self.turn, text))
        else:
            await self._deliver(self.turn, text)
        return turn_id

    async def interrupt(self, run_id, turn_id):
        if run_id != self.run_id or type(turn_id) is not int or turn_id != self.turn_id:
            return False
        if self.state != "running" or self.turn.completion is not None:
            return False
        try:
            return await self.agent.interrupt()
        except ProviderRefused as exc:
            if self.turn_id != turn_id or self.turn.completion is not None:
                return False
            raise TurnConflict("Provider declined the interrupt") from exc
        except OSError as exc:
            if self.turn_id != turn_id or self.turn.completion is not None:
                return False
            self.metrics.errors.add("timeout" if isinstance(exc, TimeoutError) else "transport")
            await self.fail_provider()
            raise WorkerUnavailable("Provider did not acknowledge the interrupt") from exc

    async def shutdown(self, task):
        # Let an already received result settle before cancelling its reader.
        if self.turn.completion is not None:
            with suppress(HistoryUnavailable, TurnConflict):
                await asyncio.shield(self.turn.completion)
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
                    if self.turn.completion is None:
                        self.metrics.usage_partial = True
                    with suppress(HistoryUnavailable, TurnConflict):
                        await self.complete("interrupted")
                    if self.turn_id is not None:
                        self.reports.finish(self.metrics, self.turn_id, "interrupted")
                self.reports.flush()
            finally:
                await self.reporter.close()
