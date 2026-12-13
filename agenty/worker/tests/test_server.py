import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from aiohttp import web
from aiohttp.test_utils import make_mocked_request
from claude_agent_sdk import ResultMessage

from agenty_worker.history import History
from agenty_worker.server import create_app
from agenty_worker.worker import AgentRejected, TurnConflict, Worker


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

    async def test_provider_crash_retires_interactive_worker(self):
        self.worker.ready()
        with self.assertLogs(level="ERROR"), patch.object(self.worker.agent, "run", side_effect=RuntimeError):
            await self.worker.run()
        self.assertTrue(self.worker.finished.is_set())
        self.assertEqual(self.worker.outcome, "interrupted")

    async def test_ambiguous_timeout_does_not_admit_a_second_turn(self):
        worker = Worker("codex", None, self.history)
        worker.ready()
        with self.assertLogs(level="ERROR"), patch.object(worker.agent, "call", side_effect=TimeoutError):
            with self.assertRaises(AgentRejected):
                await worker.submit("first")
        worker.agent.notification("turn/started", {"turn": {"id": "old"}})
        with self.assertRaises(TurnConflict):
            await worker.submit("second")
        self.assertTrue(worker.finished.is_set())

    async def test_stale_codex_completion_is_ignored(self):
        worker = Worker("codex", None, self.history)
        worker.ready()
        worker.start_turn("new turn")
        agent = worker.agent
        agent.notification("turn/started", {"turn": {"id": "new"}})
        agent.notification("item/completed", {"turnId": "old", "item": {
            "type": "agentMessage", "id": "m", "phase": "final_answer", "text": "wrong"}})
        agent.notification("turn/completed", {"turn": {"id": "old", "status": "completed"}})
        self.assertEqual(worker.state, "running")
        self.assertIsNone(agent.final_answer)
        self.assertEqual(agent.turn_id, "new")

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

    def test_bypass_is_only_available_for_one_shot_workers(self):
        with self.assertRaisesRegex(ValueError, "one-shot"):
            Worker("codex", None, self.history, policy="bypass")

    def test_removed_policy_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "WORKER_POLICY"):
            Worker("claude", None, self.history, one_shot=True, policy="unattended")

    async def test_codex_permissions_on_start_and_resume(self):
        for one_shot, policy, sandbox, approval in [
            (True, None, "danger-full-access", "never"),
            (True, "ask", "workspace-write", "on-request"),
            (False, None, "workspace-write", "on-request"),
        ]:
            for previous in (None, "saved"):
                with self.subTest(one_shot=one_shot, policy=policy, previous=previous):
                    worker = Worker("codex", None, self.history, one_shot=one_shot, policy=policy)
                    agent = worker.agent
                    with (
                        patch("asyncio.create_subprocess_exec"),
                        patch.object(agent, "read_events"),
                        patch.object(agent, "write"),
                        patch.object(agent, "call", return_value={"thread": {"id": "test"}}) as rpc,
                        patch.object(worker, "provider_session", return_value=previous),
                    ):
                        await agent.run()
                    worker.finish("idle")
                    method, params = rpc.await_args.args
                    self.assertEqual(method, "thread/resume" if previous else "thread/start")
                    self.assertEqual(params["sandbox"], sandbox)
                    self.assertEqual(params["approvalPolicy"], approval)

    async def test_claude_permissions(self):
        for one_shot, policy, mode in [
            (True, None, "bypassPermissions"),
            (True, "ask", "default"),
            (False, None, "default"),
        ]:
            with self.subTest(one_shot=one_shot, policy=policy):
                worker = Worker("claude", None, self.history, one_shot=one_shot, policy=policy)
                with patch("claude_agent_sdk.ClaudeSDKClient") as sdk:
                    sdk.return_value.__aenter__.return_value = MagicMock()
                    await worker.agent.run()
                worker.finish("idle")
                options = sdk.call_args.args[0]
                self.assertEqual(options.permission_mode, mode)
                self.assertEqual(options.can_use_tool is None, mode == "bypassPermissions")

    async def test_submission_replay_and_policy_are_independent_of_lifetime(self):
        worker = Worker("codex", None, self.history, one_shot=True, policy="ask", run_id="first")
        self.assertEqual(worker.policy, "ask")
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
