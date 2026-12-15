import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, patch

from agenty_worker.history import History
from agenty_worker.worker import TurnConflict, Worker
from tests.worker_case import WorkerCase


class WorkerTests(WorkerCase):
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
        self.assertFalse(self.worker.pending_requests())
        self.assertEqual(self.history.snapshot()["requests"][0]["status"], "cancelled")

    def test_bypass_is_only_available_for_one_shot_workers(self):
        with self.assertRaisesRegex(ValueError, "one-shot"):
            Worker("codex", None, self.history, policy="bypass")

    def test_removed_policy_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "WORKER_POLICY"):
            Worker("claude", None, self.history, one_shot=True, policy="unattended")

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
