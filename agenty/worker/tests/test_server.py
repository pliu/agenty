import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock, patch

from aiohttp import web
from aiohttp.test_utils import make_mocked_request
from claude_agent_sdk import ResultMessage

from agenty_worker.history import History
from agenty_worker.server import create_app
from agenty_worker.worker import Worker


class WorkerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        state = TemporaryDirectory()
        self.addCleanup(state.cleanup)
        self.history = History(Path(state.name) / "history.sqlite3")
        self.addCleanup(self.history.close)
        self.worker = Worker("claude", None, self.history)

    async def test_proxy_request_for_previous_pod_is_rejected(self):
        with patch.dict("os.environ", WORKER_POD_UID="new-pod"):
            app = create_app(self.worker, "")
        app.freeze()
        for uid, expected in [("new-pod", 200), ("old-pod", 409)]:
            request = make_mocked_request("GET", "/messages", headers={"Agenty-Worker-UID": uid}, app=app)
            handler = (await app.router.resolve(request)).handler
            try:
                response = await app.middlewares[0](request, handler)
            except web.HTTPException as error:
                response = error
            self.assertEqual(response.status, expected)

    async def test_large_approval_can_be_recovered_and_is_cancelled_with_turn(self):
        self.worker.ready()
        self.worker.start_turn("test")
        approval = asyncio.create_task(self.worker.ask("approval", {"input": "x" * 300_000}))
        await asyncio.sleep(0)
        self.assertIn(b"event: snapshot.required", self.worker.stream.events[-1][1])
        self.assertEqual(self.history.snapshot()["requests"][0]["status"], "pending")

        self.worker.complete({"status": "interrupted"})
        with self.assertRaises(asyncio.CancelledError):
            await approval
        self.assertFalse(self.worker.pending)
        self.assertEqual(self.history.snapshot()["requests"][0]["status"], "cancelled")

    async def test_codex_turn_notification_survives_late_rpc_timeout(self):
        worker = Worker("codex", None, self.history)
        agent = worker.agent
        agent.thread_id = "thread"
        worker.ready()
        worker.start_turn("test")

        async def delayed_response(method, params):
            agent.notification("turn/started", {"turn": {"id": "provider-turn"}})
            raise TimeoutError

        with patch.object(agent, "call", delayed_response):
            await agent.send("test")
        self.assertEqual(worker.state, "running")
        self.assertEqual(agent.turn_id, "provider-turn")

    async def test_claude_interrupt_during_streaming_or_tool_use(self):
        for reason in ("aborted_streaming", "aborted_tools"):
            with self.subTest(reason=reason):
                async def messages():
                    self.worker.start_turn("test")
                    yield ResultMessage(
                        subtype="success", duration_ms=0, duration_api_ms=0, is_error=False,
                        num_turns=1, session_id="fixture", terminal_reason=reason,
                    )

                with patch("claude_agent_sdk.ClaudeSDKClient") as sdk:
                    client = sdk.return_value.__aenter__.return_value
                    client.receive_messages = messages
                    await self.worker.agent.run()
                self.assertEqual(self.history.snapshot()["messages"][-1]["status"], "interrupted")

    async def test_submission_replay_and_policy_are_independent_of_lifetime(self):
        worker = Worker("codex", None, self.history, one_shot=True, policy="ask", run_id="first")
        self.assertFalse(worker.unattended)
        worker.ready()
        app = create_app(worker, "")
        app.freeze()
        with patch.object(worker.agent, "send", new_callable=AsyncMock) as send:
            for _ in range(2):
                request = make_mocked_request("POST", "/messages", headers={"Idempotency-Key": "first"}, app=app)
                request.json = AsyncMock(return_value={"text": "task"})
                handler = (await app.router.resolve(request)).handler
                response = await handler(request)
                self.assertEqual(response.status, 202)
            await worker.dispatch
            send.assert_awaited_once_with("task")
        self.assertEqual(len(self.history.snapshot()["messages"]), 2)
        self.assertEqual(self.history.snapshot()["messages"][0]["run_id"], "first")
        interactive = Worker("claude", None, self.history, policy="unattended")
        self.assertEqual(await interactive.ask("approval", {}), {"allow": False})

    async def test_deltas_are_batched_and_completion_is_durable(self):
        self.worker.ready()
        self.worker.start_turn("task")
        before = self.history.db.total_changes
        for _ in range(20):
            self.worker.emit("text.delta", {"text": "a"})
        self.assertEqual(self.history.db.total_changes, before)
        self.assertEqual(self.history.snapshot()["messages"][-1]["text"], "a" * 20)
        self.worker.emit("text.delta", {"text": "b"})
        self.worker.complete({"status": "completed", "result": "final"})
        row = self.history.db.execute("SELECT reply, status FROM turns").fetchone()
        self.assertEqual(tuple(row), ("final", "completed"))
