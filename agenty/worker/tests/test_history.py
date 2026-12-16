import unittest
from unittest.mock import AsyncMock

from aiohttp import web
from aiohttp.test_utils import TestServer

from agenty_worker.history import CoordinatorHistory, HistoryUnavailable
from agenty_worker.worker import Worker, WorkerUnavailable


class CoordinatorHistoryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.requests = []
        self.responses = []

        async def write(request):
            self.requests.append(await request.json())
            return self.responses.pop(0)

        app = web.Application()
        app.router.add_post("/turn", write)
        server = TestServer(app)
        await server.start_server()
        self.addAsyncCleanup(server.close)
        history = CoordinatorHistory(str(server.make_url("/turn")), "pod")
        self.worker = Worker("claude", None, history, run_id="run")
        self.worker.agent.send = AsyncMock()
        self.worker.ready()

    async def test_retry_is_distinct_from_resubmission(self):
        receipt = dict(turn_id=13, status="running", dispatch=True)
        self.responses = [
            web.Response(status=503), web.json_response(receipt),
            web.json_response(dict(receipt, dispatch=False)),
            web.json_response(dict(receipt, status="completed", dispatch=False)),
        ]
        for _ in range(2):
            self.assertEqual(await self.worker.submit("hello", "key"), 13)
        self.worker.agent.send.assert_awaited_once_with("hello")
        await self.worker.complete("completed", answer="world")
        first, retry, duplicate, finish = self.requests
        self.assertEqual(first, retry)
        self.assertNotEqual(first["attempt"], duplicate["attempt"])
        self.assertTrue(duplicate["lookup_only"])
        self.assertEqual(finish, dict(run_id="run", worker_id="pod", turn_id=13,
                                      status="completed", reply="world", failure=""))
        snapshot = self.worker.snapshot()
        self.assertEqual(snapshot["last_admitted"], 13)
        self.assertIsNone(snapshot["turn_id"])
        self.assertNotIn("messages", snapshot)

    async def test_stale_worker_does_not_dispatch(self):
        self.responses = [web.Response(status=409)]
        with self.assertRaises(HistoryUnavailable):
            await self.worker.submit("hello", "key")
        self.worker.agent.send.assert_not_awaited()
        self.assertEqual(self.worker.outcome, "interrupted")

    async def test_busy_lookup_outage_does_not_stop_the_turn(self):
        receipt = dict(turn_id=13, status="running", dispatch=True)
        self.responses = [
            web.json_response(receipt), *[web.Response(status=503) for _ in range(3)],
            web.json_response(dict(receipt, dispatch=False, status="completed")),
        ]
        await self.worker.submit("hello", "key")
        with self.assertRaises(HistoryUnavailable):
            await self.worker.submit("hello", "key")
        await self.worker.complete("completed", answer="world")
        self.assertEqual(self.worker.state, "ready")
        self.worker.agent.send.assert_awaited_once_with("hello")

    async def test_lost_admission_ack_cannot_confirm_an_unbound_turn(self):
        self.responses = [
            *[web.Response(status=503) for _ in range(3)],
            web.json_response(dict(turn_id=13, status="running", dispatch=False)),
        ]
        with self.assertRaises(HistoryUnavailable):
            await self.worker.submit("hello", "key")
        with self.assertRaises(WorkerUnavailable):
            await self.worker.submit("hello", "key")
        self.worker.agent.send.assert_not_awaited()
        self.assertTrue(self.requests[-1]["lookup_only"])

    async def test_lost_completion_ack_retries_the_exact_answer(self):
        receipt = dict(turn_id=13, status="running", dispatch=True)
        self.responses = [
            web.json_response(receipt), web.Response(status=503),
            web.json_response(dict(receipt, dispatch=False, status="completed")),
        ]
        await self.worker.submit("hello", "key")
        await self.worker.complete("completed", answer="world")
        self.assertEqual(self.requests[-1], self.requests[-2])
        self.assertEqual(self.requests[-1]["reply"], "world")
