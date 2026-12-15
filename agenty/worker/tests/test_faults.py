import asyncio
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock

from aiohttp.test_utils import make_mocked_request

from agenty_worker.__main__ import termination_message
from agenty_worker.agents.base import ProviderRefused
from agenty_worker.agents.rpc import JsonRPC
from agenty_worker.agents.usage import CodexUsage
from agenty_worker.history import History
from agenty_worker.metrics import TurnMetrics
from agenty_worker.reader import create_reader
from agenty_worker.server import create_app
from agenty_worker.worker import Worker


class FaultTests(unittest.IsolatedAsyncioTestCase):
    def worker(self, **options):
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.source = Path(root.name) / "history.sqlite3"
        history = History(self.source)
        self.addCleanup(history.close)
        return Worker("codex", None, history, state_dir=self.source.parent, **options)

    async def test_history_failure_retires_provider(self):
        for one_shot in (False, True):
            worker = self.worker(one_shot=one_shot)

            async def provider():
                worker.ready()
                worker.start_turn("task")
                worker.history.db.execute("PRAGMA query_only=ON")
                worker.complete("completed", answer="reply")

            worker.agent.run = provider
            await worker.run()
            self.assertTrue(worker.finished.is_set())
            app = create_app(worker, "")
            app.freeze()
            response = await app._handle(make_mocked_request("GET", "/healthz", app=app))
            self.assertEqual(response.status, 503)

    async def test_rpc_distinguishes_provider_errors_from_bad_replies(self):
        refusal = {"code": -32602, "message": "turn already ended"}
        for message, expected in [
            ({"error": refusal}, ProviderRefused),
            ({"error": {"message": "bad reply"}}, ConnectionError),
            ({"error": refusal, "result": {}}, ConnectionError),
            ({}, ConnectionError),
        ]:
            future = asyncio.get_running_loop().create_future()
            JsonRPC.resolve(future, message)
            with self.assertRaises(expected):
                await future

    async def test_timeout_covers_pipe_backpressure(self):
        rpc = JsonRPC(None, None, timeout=0.1)
        async with rpc.connect(sys.executable, "-c", "import time; time.sleep(5)"):
            async with asyncio.timeout(2):
                with self.assertRaises(TimeoutError):
                    await rpc.call("test", {"body": "x" * (768 * 1024)})
            self.assertEqual(rpc.calls, {})

    async def test_invalid_request_gets_a_reply(self):
        rpc = JsonRPC(None, AsyncMock(side_effect=KeyError("missing")))
        rpc.write = AsyncMock()
        with self.assertLogs(level="ERROR"):
            await rpc.respond(3, "request", {})
        self.assertEqual(rpc.write.await_args.args[0]["error"]["code"], -32603)

    async def test_read_only_snapshot_and_shutdown_evidence(self):
        worker = self.worker()
        worker.ready()
        turn = worker.start_turn("prompt")
        worker.complete("completed", answer="answer")
        before = worker.history.snapshot()
        reader = create_reader(self.source, "uid")
        reader.freeze()
        for uid, status in [("old", 409), ("uid", 200)]:
            req = make_mocked_request("GET", "/messages", headers={"Agenty-Worker-UID": uid}, app=reader)
            if status == 409:
                from aiohttp import web
                with self.assertRaises(web.HTTPConflict):
                    await reader._handle(req)
            else:
                response = await reader._handle(req)
                self.assertIn("answer", response.text)
        self.assertEqual(worker.history.snapshot(), before)
        self.assertEqual(termination_message(worker).splitlines(), ["interrupted", str(turn), str(turn)])
        self.assertEqual(termination_message(None), "startup_failed")
        worker.save_provider_session("first")
        worker.save_provider_session(None)
        self.assertEqual(worker.provider_session(), "first")

    async def test_unkeyed_completed_turn_wins_over_late_failure(self):
        worker = self.worker()
        worker.ready()

        async def send(_):
            worker.complete("completed", answer="answer")
            raise RuntimeError("late failure")

        worker.agent.send = send
        with self.assertLogs(level="ERROR"):
            self.assertEqual(await worker.submit("hello"), worker.last_admitted)

    def test_inconsistent_usage_does_not_advance_baseline(self):
        for field, parent in [("cachedInputTokens", "inputTokens"), ("reasoningOutputTokens", "outputTokens")]:
            usage = CodexUsage()
            usage.update({"total": {parent: 100}, "last": {parent: 1}}, TurnMetrics())
            metrics = TurnMetrics()
            usage.update({"total": {parent: 110, field: 20}}, metrics)
            self.assertTrue(metrics.usage_partial)
            self.assertFalse(metrics.tokens)
            usage.update({"total": {parent: 120}}, metrics)
            self.assertEqual(sum(metrics.tokens["unknown"].values()), 20)
            metrics = TurnMetrics()
            CodexUsage().update({"total": {parent: 100, field: 50}, "last": {parent: 1, field: 2}}, metrics)
            self.assertTrue(metrics.usage_partial)
            self.assertFalse(metrics.tokens)

    async def test_protocol_contract(self):
        fixture = Path(__file__).resolve().parents[2] / "contracts" / "worker.json"
        protocol = json.loads(fixture.read_text())["protocol"]
        worker = self.worker(one_shot=True, run_id=protocol["interrupt"]["run_id"])
        worker.reporter.submit = lambda report: None
        worker.reports.previous_turn_id = protocol["receipt"]["turn_id"]
        worker.supervisor.finish("idle")
        self.assertEqual(termination_message(worker), protocol["previous_only"])
        worker = self.worker(one_shot=True, run_id="run")
        worker.ready()
        while worker.history.event_id < protocol["receipt"]["turn_id"] - 1:
            worker.emit("tool", {})
        worker.start_turn("task")
        worker.complete("completed", answer="x" * (300 * 1024))
        self.assertEqual(termination_message(worker), protocol["exit"])
        frame = worker.stream.events[-1][1].decode()
        self.assertEqual(json.loads(frame.split("data: ")[1]), protocol["oversized"])

    def test_optional_notifications_and_required_turn_identity(self):
        worker = self.worker()
        worker.ready()
        worker.start_turn("hello")
        agent = worker.agent
        agent.notification("turn/started", {"turn": {"id": "a"}})
        for kind in ("item/started", "item/completed", "model/rerouted",
                     "item/agentMessage/delta", "serverRequest/resolved"):
            agent.notification(kind, {})
        self.assertEqual(worker.state, "running")
        with self.assertRaises(ValueError):
            agent.notification("turn/completed", {"turn": {"status": "completed"}})
