import asyncio
from unittest.mock import AsyncMock

from agenty_worker.history import HistoryUnavailable, WorkerChanged
from agenty_worker.worker import Worker, WorkerUnavailable
from tests.worker_case import FakeHistory, WorkerCase


class TurnTests(WorkerCase):
    @staticmethod
    def pause_completion(history):
        entered, release = asyncio.Event(), asyncio.Event()
        finish = history.finish

        async def paused(*args):
            entered.set()
            await release.wait()
            await finish(*args)

        history.finish = AsyncMock(side_effect=paused)
        return entered, release

    async def test_codex_start_reply_during_completion(self):
        for status in ("completed", "failed"):
            with self.subTest(status=status):
                await self.codex_start_reply(status)

    async def codex_start_reply(self, status):
        worker = Worker("codex", None, FakeHistory())
        worker.ready()
        agent = worker.agent
        entered, release = self.pause_completion(worker.history)
        turn = {"turn": {"id": "remote", "status": status}}

        async def call(*args):
            await agent.notification("turn/started", turn)
            self.reader = asyncio.create_task(agent.notification("turn/completed", turn))
            await entered.wait()
            return turn

        agent.rpc.call = call
        try:
            tid = await asyncio.wait_for(worker.submit("hello"), 1)
        finally:
            release.set()
            await self.reader
        self.assertEqual(worker.state, "ready")
        self.assertEqual(worker.history.turns[tid]["status"], status)
        worker.history.finish.assert_awaited_once()
        await worker.admit("next")
        await agent.notification("turn/completed", turn)
        self.assertEqual(worker.state, "running")

    async def test_shutdown_drains_terminal_write_once(self):
        worker = Worker("claude", None, self.history, one_shot=True)
        entered, release = self.pause_completion(worker.history)

        async def run():
            worker.ready()
            await worker.admit("hello")
            await worker.complete("completed", answer="a\x00b")

        worker.agent.run = run
        task = asyncio.create_task(worker.run())
        await asyncio.wait_for(entered.wait(), 1)
        shutdown = asyncio.create_task(worker.shutdown(task))
        await asyncio.sleep(0)
        release.set()
        await asyncio.wait_for(shutdown, 1)
        worker.history.finish.assert_awaited_once()
        self.assertEqual(self.history.turns[1]["result"], "a\ufffdb")
        self.assertEqual(worker.outcome, "completed")

    async def test_late_claude_timeout_leaves_next_turn_running(self):
        entered, release = asyncio.Event(), asyncio.Event()

        async def query(text):
            entered.set()
            await release.wait()
            raise TimeoutError

        worker = self.worker
        worker.ready()
        worker.agent.client = AsyncMock()
        worker.agent.client.query.side_effect = query
        first = asyncio.create_task(worker.submit("first"))
        await asyncio.wait_for(entered.wait(), 1)
        await worker.complete("completed")
        second, _ = await worker.admit("second")
        release.set()
        self.assertEqual(await first, 1)
        self.assertEqual(worker.state, "running")
        self.assertEqual(worker.turn_id, second)
        self.assertFalse(worker.metrics.errors)

    async def test_failed_lookup_only_retires_worker_on_identity_change(self):
        self.worker.ready()
        await self.worker.admit("first", "key")
        self.history.admit = AsyncMock(side_effect=[HistoryUnavailable(), WorkerChanged()])
        with self.assertRaises(HistoryUnavailable):
            await self.worker.submit("first", "key")
        self.assertEqual(self.worker.state, "running")
        with self.assertRaises(WorkerChanged):
            await self.worker.submit("first", "key")
        self.assertTrue(self.worker.finished.is_set())

    async def test_stopping_during_one_shot_admission_never_acknowledges_retry(self):
        worker = Worker("claude", None, self.history, one_shot=True, run_id="run")
        worker.ready()
        worker.agent.send = AsyncMock()
        admit = self.history.admit

        async def stop(*args):
            self.assertIsNone(worker.supervisor.idle_timer)
            receipt = await admit(*args)
            worker.supervisor.finish("interrupted")
            return receipt

        self.history.admit = stop
        for _ in range(2):
            with self.assertRaises(WorkerUnavailable):
                await worker.submit("prompt")
        worker.agent.send.assert_not_called()
