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
from agenty_worker.history import HistoryUnavailable
from agenty_worker.metrics import TurnMetrics
from agenty_worker.server import create_app
from agenty_worker.worker import Worker
from tests.worker_case import FakeHistory


class FaultTests(unittest.IsolatedAsyncioTestCase):
    def worker(self, **options):
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        return Worker("codex", None, FakeHistory(), state_dir=Path(root.name), **options)

    async def test_history_failure_retires_provider(self):
        for one_shot in (False, True):
            worker = self.worker(one_shot=one_shot)

            async def provider():
                worker.ready()
                await worker.admit("task")
                worker.history.finish = AsyncMock(side_effect=HistoryUnavailable)
                await worker.complete("completed", answer="reply")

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

    def test_provider_state_and_termination(self):
        worker = self.worker()
        self.assertEqual(termination_message(worker), "interrupted")
        self.assertEqual(termination_message(None), "startup_failed")
        worker.save_provider_session("first")
        worker.save_provider_session(None)
        self.assertEqual(worker.provider_session(), "first")

    async def test_unkeyed_completed_turn_wins_over_late_failure(self):
        worker = self.worker()
        worker.ready()

        async def send(_):
            await worker.complete("completed", answer="answer")
            raise RuntimeError("late failure")

        worker.agent.send = send
        with self.assertNoLogs(level="ERROR"):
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
        worker.supervisor.finish("idle")
        self.assertEqual(termination_message(worker), protocol["idle"])
        worker = self.worker(one_shot=True, run_id="run")
        worker.ready()
        worker.history.admit = AsyncMock(return_value={**protocol["receipt"], "dispatch": True})
        worker.history.finish = AsyncMock()
        await worker.admit("task")
        await worker.complete("completed", answer="x" * (300 * 1024))
        self.assertEqual(termination_message(worker), protocol["exit"])
        frame = worker.stream.events[-1][1].decode()
        self.assertEqual(json.loads(frame.split("data: ")[1]), protocol["oversized"])

    async def test_optional_notifications_and_required_turn_identity(self):
        worker = self.worker()
        worker.ready()
        await worker.admit("hello")
        agent = worker.agent
        await agent.notification("turn/started", {"turn": {"id": "a"}})
        for kind in ("item/started", "item/completed", "model/rerouted",
                     "item/agentMessage/delta", "serverRequest/resolved"):
            await agent.notification(kind, {})
        self.assertEqual(worker.state, "running")
        with self.assertRaises(ValueError):
            await agent.notification("turn/completed", {"turn": {"status": "completed"}})
