from unittest.mock import MagicMock, patch

from claude_agent_sdk import ResultMessage

from agenty_worker.worker import AgentRejected, TurnConflict, Worker
from tests.worker_case import WorkerCase


class AgentTests(WorkerCase):
    async def test_codex_turn_notification_survives_late_rpc_timeout(self):
        worker = Worker("codex", None, self.history)
        agent = worker.agent
        agent.thread_id = "thread"
        worker.ready()
        await worker.admit("test")

        async def delayed_response(method, params):
            await agent.notification("turn/started", {"turn": {"id": "provider-turn"}})
            raise TimeoutError

        with patch.object(agent.rpc, "call", delayed_response):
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
        with self.assertLogs(level="ERROR"), patch.object(worker.agent.rpc, "call", side_effect=TimeoutError):
            with self.assertRaises(AgentRejected):
                await worker.submit("first")
        await worker.agent.notification("turn/started", {"turn": {"id": "old"}})
        with self.assertRaises(TurnConflict):
            await worker.submit("second")
        self.assertTrue(worker.finished.is_set())

    async def test_stale_codex_completion_is_ignored(self):
        worker = Worker("codex", None, self.history)
        worker.ready()
        await worker.admit("new turn")
        agent = worker.agent
        await agent.notification("turn/started", {"turn": {"id": "new"}})
        await agent.notification("item/completed", {"turnId": "old", "item": {
            "type": "agentMessage", "id": "m", "phase": "final_answer", "text": "wrong"}})
        await agent.notification("turn/completed", {"turn": {"id": "old", "status": "completed"}})
        self.assertEqual(worker.state, "running")
        self.assertIsNone(agent.final_answer)
        self.assertEqual(agent.turn_id, "new")

    async def test_claude_interrupt_during_streaming_or_tool_use(self):
        for reason in ("aborted_streaming", "aborted_tools"):
            with self.subTest(reason=reason):
                async def messages():
                    await self.worker.admit("test")
                    yield ResultMessage(
                        subtype="success", duration_ms=0, duration_api_ms=0, is_error=False,
                        num_turns=1, session_id="fixture", terminal_reason=reason,
                    )

                with patch("claude_agent_sdk.ClaudeSDKClient") as sdk:
                    client = sdk.return_value.__aenter__.return_value
                    client.receive_messages = messages
                    await self.worker.agent.run()
                self.assertEqual(self.history.turns[self.worker.last_admitted]["status"], "interrupted")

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
                        patch.object(agent.rpc, "read_events"),
                        patch.object(agent.rpc, "write"),
                        patch.object(agent.rpc, "call", return_value={"thread": {"id": "test"}}) as rpc,
                        patch.object(worker, "provider_session", return_value=previous),
                    ):
                        await agent.run()
                    worker.supervisor.finish("idle")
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
                worker.supervisor.finish("idle")
                options = sdk.call_args.args[0]
                self.assertEqual(options.permission_mode, mode)
                self.assertEqual(options.can_use_tool is None, mode == "bypassPermissions")

    async def test_codex_progress_and_provider_errors_stay_out_of_history(self):
        worker = Worker("codex", None, self.history)
        worker.ready()
        for status in ("failed", "interrupted", "completed"):
            await worker.admit("prompt")
            notify = worker.agent.notification
            await notify("turn/started", {"turn": {"id": status}})
            await notify("item/agentMessage/delta", {"turnId": status, "itemId": "i", "delta": "progress"})
            await notify("turn/completed", {"turn": {"id": status, "status": status, "error": {
                "message": "private", "codexErrorInfo": "rateLimitExceeded"}}})
            message = self.history.turns[worker.last_admitted]
            self.assertFalse(message["result"])
            self.assertNotIn("partial_text", message)
            self.assertEqual(message["status"], status)
            self.assertNotIn("private", str(message))
            if status == "failed":
                self.assertEqual(message["failure"], "rate_limit")

    async def test_startup_failure_classification(self):
        for failure, outcome in [(ConnectionError(), "interrupted"), (TimeoutError(), "interrupted"),
                                 (ValueError(), "startup_failed"), (FileNotFoundError(), "startup_failed")]:
            with self.subTest(failure=failure):
                worker = Worker("codex", None, self.history)
                with self.assertLogs(level="ERROR"), patch.object(worker.agent, "run", side_effect=failure):
                    await worker.run()
                self.assertEqual(worker.outcome, outcome)

    async def test_codex_start_is_bound_to_one_submission(self):
        worker = Worker("codex", None, self.history)
        agent = worker.agent
        worker.ready()

        async def reply(method, params):
            # RPC reply before notification for A, notification first for B.
            if params["input"][0]["text"] == "A":
                return {"turn": {"id": "a"}}
            await agent.notification("turn/started", {"turn": {"id": "a"}})
            await agent.notification("turn/completed", {"turn": {"id": "a", "status": "failed"}})
            await agent.notification("turn/started", {"turn": {"id": "b"}})
            return {"turn": {"id": "b"}}

        with patch.object(agent.rpc, "call", reply):
            await worker.submit("A")
            await agent.notification("turn/started", {"turn": {"id": "a"}})
            await agent.notification("turn/completed", {"turn": {"id": "a", "status": "completed"}})
            turn = await worker.submit("B")
            self.assertEqual(agent.turn_id, "b")
            await agent.notification("turn/completed", {"turn": {"id": "b", "status": "completed"}})
            self.assertEqual(self.history.turns[turn]["status"], "completed")
            self.assertEqual(worker.state, "ready")

    async def test_codex_retires_on_conflicting_start_response(self):
        worker = Worker("codex", None, self.history)
        worker.ready()

        async def reply(method, params):
            await worker.agent.notification("turn/started", {"turn": {"id": "a"}})
            return {"turn": {"id": "b"}}

        with self.assertLogs(level="ERROR"), patch.object(worker.agent.rpc, "call", reply):
            with self.assertRaises(AgentRejected):
                await worker.submit("test")
        self.assertEqual(worker.outcome, "interrupted")
