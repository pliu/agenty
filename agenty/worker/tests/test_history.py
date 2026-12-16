import unittest
from unittest.mock import AsyncMock

from aiohttp import web
from aiohttp.test_utils import TestServer

from agenty_worker.history import CoordinatorHistory, HistoryUnavailable
from agenty_worker.worker import Worker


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
