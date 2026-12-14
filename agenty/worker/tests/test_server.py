import asyncio
from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer, make_mocked_request
from claude_agent_sdk import ResultMessage

from agenty_worker.history import History
from agenty_worker.server import MAX_KEY_BYTES, create_app
from agenty_worker.worker import AgentRejected, TurnConflict, Worker


class WorkerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        state = TemporaryDirectory()
        self.addCleanup(state.cleanup)
        self.state_path = state.name
        self.history = History(Path(state.name) / "history.sqlite3")
        self.addCleanup(self.history.close)
        self.worker = Worker("claude", None, self.history)

    async def test_interrupt_timeout_retires_provider(self):
        self.worker.ready()
        turn = self.worker.start_turn("task")
        self.worker.agent.interrupt = AsyncMock(side_effect=TimeoutError)
        self.worker.run = AsyncMock()
        async with TestClient(TestServer(create_app(self.worker, ""))) as client:
            response = await client.post("/interrupt", json={"run_id": "", "turn_id": turn})
            self.assertEqual(response.status, 503)
            self.assertEqual((await client.get("/healthz")).status, 503)
            self.assertEqual(self.history.turn(turn)["status"], "failed")
            self.assertTrue(self.worker.finished.is_set())

    def test_only_success_can_publish_an_answer(self):
        self.worker.ready()
        self.worker.start_turn("task")
        self.worker.emit("text.delta", {"text": "partial work"})
        self.worker.complete("failed", answer="private provider error")
        reply = self.history.snapshot()["messages"][-1]
        self.assertEqual(reply["partial_text"], "partial work")
        self.assertEqual(reply["text"], "")
        self.assertNotIn(b"private provider error", self.worker.stream.events[-1][1])

    def test_oversized_events_are_not_failures(self):
        for kind in ("tool", "text.delta"):
            self.worker.emit(kind, {"text": "x" * 300000})
            frame = self.worker.stream.events[-1][1]
            self.assertNotIn(b"agent.error", frame)
            self.assertLess(len(frame), 256 * 1024)

    def test_empty_volume_has_no_messages(self):
        from agenty_worker.reader import read_snapshot
        source = Path(self.state_path) / "empty.sqlite3"
        self.assertEqual(read_snapshot(source), {"messages": [], "requests": [], "through_event_id": 0})
        self.assertFalse(source.exists())

    def test_policy_contract(self):
        fixture = Path(__file__).resolve().parents[2] / "contracts" / "worker.json"
        contract = json.loads(fixture.read_text())
        self.assertEqual(contract["max_key_bytes"], MAX_KEY_BYTES)
        for entry in contract["policies"]:
            opts = {"one_shot": entry["mode"] == "one-shot", "policy": entry["policy"] or None}
            with self.subTest(entry=entry):
                if entry["expected"]:
                    self.assertEqual(Worker("codex", None, self.history, **opts).policy, entry["expected"])
                else:
                    with self.assertRaises(ValueError):
                        Worker("codex", None, self.history, **opts)

    async def test_prompt_body_limit(self):
        fixture = Path(__file__).resolve().parents[2] / "contracts" / "worker.json"
        limit = json.loads(fixture.read_text())["max_prompt_bytes"]
        text = "x" * (limit - len('{"text":""}'))
        body = ('{"text":"' + text + '"}').encode()
        self.worker.run = AsyncMock()
        self.worker.submit = AsyncMock(return_value=1)
        async with TestClient(TestServer(create_app(self.worker, ""))) as client:
            headers = {"Content-Type": "application/json"}
            for data, status in [(body, 202), (body + b" ", 413)]:
                response = await client.post("/messages", data=BytesIO(data), headers=headers)
                self.assertEqual(response.status, status)
                await response.read()
            self.worker.submit.assert_awaited_once_with(text, None, expected_run=None)
            response = await client.post("/requests/missing", data=BytesIO(body), headers=headers)
            self.assertEqual(response.status, 413)

    async def test_proxy_request_for_previous_pod_is_rejected(self):
        app = create_app(self.worker, "", pod_uid="new-pod")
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

        self.worker.complete("interrupted")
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
        self.worker.complete("completed", answer="final")
        row = self.history.db.execute("SELECT reply, status FROM turns").fetchone()
        self.assertEqual(tuple(row), ("final", "completed"))

    async def test_failed_receipt_replay_and_fresh_send(self):
        self.worker.run = AsyncMock()
        self.worker.ready()
        self.worker.agent.send = AsyncMock(side_effect=[RuntimeError("rejected"), None])
        async with TestClient(TestServer(create_app(self.worker, ""))) as client:
            async def send(key):
                return await client.post("/messages", json={"text": "work"}, headers={"Idempotency-Key": key})
            with self.assertLogs(level="ERROR"):
                failed = await send("intent")
            replay = await send("intent")
            self.assertEqual((failed.status, replay.status), (409, 409))
            receipt = await failed.json()
            fixture = Path(__file__).resolve().parents[2] / "contracts" / "worker.json"
            self.assertEqual(receipt["code"], json.loads(fixture.read_text())["terminal_code"])
            self.assertEqual(receipt["status"], "failed")
            self.assertEqual(await replay.json(), receipt)
            self.worker.agent.send.assert_awaited_once()
            new = await send("fresh")
            self.assertEqual(new.status, 202)
            self.assertNotEqual((await new.json())["turn_id"], receipt["turn_id"])
            self.assertEqual(self.worker.agent.send.await_count, 2)

    async def test_interactive_receipt_survives_replacement(self):
        self.worker.ready()
        with patch.object(self.worker.agent, "send", new_callable=AsyncMock) as send:
            first = await self.worker.submit("hi", "intent")
            self.assertEqual(await self.worker.submit("hi", "intent"), first)
            self.worker.complete("completed", answer="done")
            self.assertEqual(await self.worker.submit("hi", "intent"), first)
            send.assert_awaited_once_with("hi")
        self.history.close()
        history = History(Path(self.state_path) / "history.sqlite3")
        self.addCleanup(history.close)
        replacement = Worker("codex", None, history, run_id="next")
        replacement.ready()
        with patch.object(replacement.agent, "send", new_callable=AsyncMock) as send:
            self.assertEqual(await replacement.submit("hi", "intent", expected_run="old"), first)
            with self.assertRaises(TurnConflict):
                await replacement.submit("changed", "intent")
            with self.assertRaises(TurnConflict):
                await replacement.submit("hi", "fresh", expected_run="old")
            send.assert_not_awaited()
            self.assertNotEqual(await replacement.submit("hi", "fresh"), first)
            send.assert_awaited_once_with("hi")

    async def test_late_interrupt_cannot_cancel_a_different_turn(self):
        worker = Worker("codex", None, self.history, run_id="new")
        worker.ready()
        worker.run = AsyncMock()
        first = worker.start_turn("first")
        worker.complete("completed", answer="ok")
        second = worker.start_turn("second")
        worker.agent.interrupt = AsyncMock(return_value=True)
        async with TestClient(TestServer(create_app(worker, ""))) as client:
            for run, turn, code in [("new", first, 409), ("old", second, 409), ("new", second, 202)]:
                response = await client.post("/interrupt", json={"run_id": run, "turn_id": turn})
                self.assertEqual(response.status, code)
                await response.read()
            worker.agent.interrupt.assert_awaited_once()

    async def test_crash_cursors_are_always_expired(self):
        from agenty_worker.events import CursorExpired, EventStream
        from agenty_worker.history import DELTA_BATCH_SIZE

        for count in (1, 2, DELTA_BATCH_SIZE - 1, DELTA_BATCH_SIZE, DELTA_BATCH_SIZE + 1):
            path = Path(self.state_path) / f"crash-{count}.sqlite"
            original = History(path)
            stream = EventStream(original)
            stream.publish("turn.started", {"turn_id": 1, "text": "hello"})
            for _ in range(count):
                stream.publish("text.delta", {"turn_id": 1, "text": "x"})
            cursor = original.event_id
            if original._flush_timer:
                original._flush_timer.cancel()
            original.db.close()  # Simulate process death without a graceful flush.
            restored = History(path)
            self.addCleanup(restored.close)
            stream = EventStream(restored)
            stream.publish("session.ready", {})
            with self.assertRaises(CursorExpired):
                stream.subscribe(cursor)
            self.assertEqual(restored.snapshot()["messages"][-1]["status"], "interrupted")

    async def test_codex_partial_and_failure_are_distinct_from_final_answer(self):
        worker = Worker("codex", None, self.history)
        worker.ready()
        for status in ("failed", "interrupted", "completed"):
            worker.start_turn("prompt")
            notify = worker.agent.notification
            notify("turn/started", {"turn": {"id": status}})
            notify("item/agentMessage/delta", {"turnId": status, "itemId": "i", "delta": "progress"})
            notify("turn/completed", {"turn": {"id": status, "status": status, "error": {
                "message": "private", "codexErrorInfo": "rateLimitExceeded"}}})
            message = self.history.snapshot()["messages"][-1]
            self.assertEqual(message["text"], "")
            self.assertEqual(message["partial_text"], "progress")
            self.assertEqual(message["status"], status)
            self.assertNotIn("private", str(message))
            if status == "failed":
                self.assertEqual(message["failure"], "rate_limit")
