from io import BytesIO
import json
from pathlib import Path
from unittest.mock import AsyncMock, patch

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer, make_mocked_request

from agenty_worker.server import MAX_KEY_BYTES, create_app
from agenty_worker.worker import Worker
from tests.worker_case import WorkerCase


class ServerTests(WorkerCase):
    async def test_interrupt_timeout_retires_provider(self):
        self.worker.ready()
        turn, _ = await self.worker.admit("task")
        self.worker.agent.interrupt = AsyncMock(side_effect=TimeoutError)
        self.worker.run = AsyncMock()
        async with TestClient(TestServer(create_app(self.worker, ""))) as client:
            response = await client.post("/interrupt", json={"run_id": "", "turn_id": turn})
            self.assertEqual(response.status, 503)
            self.assertEqual((await client.get("/healthz")).status, 503)
            self.assertEqual(self.history.turns[turn]["status"], "failed")
            self.assertTrue(self.worker.finished.is_set())

    async def test_nul_prompt_rejected_before_admission(self):
        self.worker.run = AsyncMock()
        self.worker.ready()
        async with TestClient(TestServer(create_app(self.worker, ""))) as client:
            response = await client.post("/messages", json={"text": "a\x00b"})
            self.assertEqual(response.status, 400)
            self.assertFalse(self.history.turns)
            self.worker.agent.send = AsyncMock()
            response = await client.post("/messages", json={"text": "valid"})
            self.assertEqual(response.status, 202)
            self.worker.agent.send.assert_awaited_once_with("valid")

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

    async def test_admission_conflicts(self):
        fixture = Path(__file__).resolve().parents[2] / "contracts" / "worker.json"
        codes = json.loads(fixture.read_text())["admission_codes"]
        self.worker.run = AsyncMock()
        async with TestClient(TestServer(create_app(self.worker, "", pod_uid="current"))) as client:
            for headers, code in [
                ({"Agenty-Worker-UID": "old"}, "identity_mismatch"),
                ({"Agenty-Run-ID": "old"}, "run_changed"),
                ({}, "worker_unavailable"),
                ({"Idempotency-Key": "used"}, "turn_conflict"),
            ]:
                if code == "turn_conflict":
                    self.worker.ready()
                    await self.worker.admit("first", "used")
                response = await client.post("/messages", json={"text": "next"}, headers=headers)
                self.assertEqual(response.status, 409)
                self.assertEqual((await response.json())["code"], code)
                self.assertIn(code, codes)
                self.assertEqual("Retry-After" in response.headers, code == "worker_unavailable")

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
        self.assertEqual(len(self.history.turns), 1)
        self.assertEqual(self.history.turns[worker.last_admitted]["run_id"], "first")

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
            self.assertEqual(receipt["code"], "turn_ended")
            self.assertIn(receipt["code"], json.loads(fixture.read_text())["admission_codes"])
            self.assertEqual(receipt["status"], "failed")
            self.assertEqual(await replay.json(), receipt)
            self.worker.agent.send.assert_awaited_once()
            new = await send("fresh")
            self.assertEqual(new.status, 202)
            self.assertNotEqual((await new.json())["turn_id"], receipt["turn_id"])
            self.assertEqual(self.worker.agent.send.await_count, 2)

    async def test_late_interrupt_cannot_cancel_a_different_turn(self):
        worker = Worker("codex", None, self.history, run_id="new")
        worker.ready()
        worker.run = AsyncMock()
        first, _ = await worker.admit("first")
        await worker.complete("completed", answer="ok")
        second, _ = await worker.admit("second")
        worker.agent.interrupt = AsyncMock(return_value=True)
        async with TestClient(TestServer(create_app(worker, ""))) as client:
            for run, turn, code in [("new", first, 409), ("old", second, 409), ("new", second, 202)]:
                response = await client.post("/interrupt", json={"run_id": run, "turn_id": turn})
                self.assertEqual(response.status, code)
                await response.read()
            worker.agent.interrupt.assert_awaited_once()

    async def test_codex_interrupt_refusal_and_malformed_response(self):
        from agenty_worker.agents.base import ProviderRefused

        worker = Worker("codex", None, self.history)
        worker.ready()
        worker.run = AsyncMock()
        turn, _ = await worker.admit("task")
        await worker.agent.notification("turn/started", {"turn": {"id": "remote"}})
        worker.agent.rpc.call = AsyncMock(side_effect=[ProviderRefused("busy"), None])
        async with TestClient(TestServer(create_app(worker, ""))) as client:
            for status, state in [(409, "running"), (503, "failed")]:
                response = await client.post("/interrupt", json={"run_id": "", "turn_id": turn})
                self.assertEqual(response.status, status)
                self.assertEqual(self.history.turns[turn]["status"], state)

    async def test_claude_interrupt_connection_failure(self):
        from claude_agent_sdk import CLIConnectionError

        self.worker.ready()
        self.worker.run = AsyncMock()
        turn, _ = await self.worker.admit("task")
        self.worker.agent.client = AsyncMock()
        self.worker.agent.client.interrupt.side_effect = CLIConnectionError("offline")
        async with TestClient(TestServer(create_app(self.worker, ""))) as client:
            response = await client.post("/interrupt", json={"run_id": "", "turn_id": turn})
            self.assertEqual(response.status, 503)
            self.assertTrue(self.worker.finished.is_set())

    async def test_interrupt_failure_after_turn_changed(self):
        worker = self.worker
        worker.ready()
        worker.run = AsyncMock()
        turn, _ = await worker.admit("task")

        async def interrupt():
            await worker.complete("completed")
            await worker.admit("new")
            raise ConnectionError

        worker.agent.interrupt = interrupt
        async with TestClient(TestServer(create_app(worker, ""))) as client:
            response = await client.post("/interrupt", json={"run_id": "", "turn_id": turn})
            self.assertEqual(response.status, 409)
            self.assertNotEqual(worker.turn_id, turn)
            self.assertEqual(worker.state, "running")
