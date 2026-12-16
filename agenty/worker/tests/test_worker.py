import asyncio
import json
from unittest.mock import AsyncMock, patch

from agenty_worker.worker import TurnConflict, Worker
from tests.worker_case import WorkerCase


class WorkerTests(WorkerCase):
    async def test_only_success_can_publish_an_answer(self):
        self.worker.ready()
        await self.worker.admit("task")
        self.worker.emit("text.delta", {"text": "partial work"})
        await self.worker.complete("failed", answer="private provider error")
        reply = self.history.turns[self.worker.last_admitted]
        self.assertNotIn("partial_text", reply)
        self.assertIsNone(reply["result"])
        self.assertNotIn(b"private provider error", self.worker.stream.events[-1][1])

    def test_oversized_tool_is_truncated(self):
        self.worker.emit("tool", {"text": "x" * 300000})
        payload = self.worker.stream.events[-1][1].split(b"data: ")[1]
        self.assertEqual(json.loads(payload), {"truncated": True})

    async def test_oversized_delta_streams_in_replayable_frames(self):
        self.worker.ready()
        turn, _ = await self.worker.admit("task")
        cursor = self.worker.stream.cursor
        text = "📝" * 30000
        self.worker.emit("text.delta", {"text": text})
        frames, _ = self.worker.subscribe(cursor)
        parts = []
        for frame in frames:
            self.assertLessEqual(len(frame), 256 * 1024)
            self.assertIn(b"event: text.delta", frame)
            data = json.loads(frame.split(b"data: ")[1])
            self.assertEqual(data["turn_id"], turn)
            parts.append(data["text"])
        self.assertEqual("".join(parts), text)

    async def test_large_approval_can_be_recovered_and_is_cancelled_with_turn(self):
        self.worker.ready()
        await self.worker.admit("test")
        approval = asyncio.create_task(self.worker.ask("approval", {"input": "x" * 300_000}))
        await asyncio.sleep(0)
        self.assertIn(b"event: snapshot.required", self.worker.stream.events[-1][1])
        self.assertEqual(self.worker.snapshot()["requests"][0]["status"], "pending")

        await self.worker.complete("interrupted")
        with self.assertRaises(asyncio.CancelledError):
            await approval
        self.assertFalse(self.worker.pending_requests())
        self.assertEqual(self.worker.snapshot()["requests"], [])

    def test_bypass_is_only_available_for_one_shot_workers(self):
        with self.assertRaisesRegex(ValueError, "one-shot"):
            Worker("codex", None, self.history, policy="bypass")

    def test_removed_policy_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "WORKER_POLICY"):
            Worker("claude", None, self.history, one_shot=True, policy="unattended")

    async def test_deltas_are_live_and_replayable_but_only_final_answer_is_saved(self):
        self.worker.ready()
        await self.worker.admit("task")
        cursor = self.worker.stream.cursor
        for _ in range(100):
            self.worker.emit("text.delta", {"text": "progress"})
        snapshot = self.worker.snapshot()
        self.assertNotIn("messages", snapshot)
        self.assertNotIn("result", self.history.turns[self.worker.last_admitted])
        self.assertEqual(snapshot["through_event_id"], self.worker.stream.cursor)
        replay, queue = self.worker.subscribe(cursor)
        self.assertEqual(len(replay), 100)
        self.assertIn(b"progress", replay[0])
        self.worker.emit("text.delta", {"text": "live"})
        self.assertIn(b"live", queue.get_nowait())
        self.worker.emit("tool", {})
        await self.worker.complete("completed", answer="final")
        self.assertEqual(self.history.turns[self.worker.last_admitted]["result"], "final")

    async def test_interactive_receipt_survives_replacement(self):
        self.worker.ready()
        with patch.object(self.worker.agent, "send", new_callable=AsyncMock) as send:
            first = await self.worker.submit("hi", "intent")
            self.assertEqual(await self.worker.submit("hi", "intent"), first)
            await self.worker.complete("completed", answer="done")
            self.assertEqual(await self.worker.submit("hi", "intent"), first)
            send.assert_awaited_once_with("hi")
        replacement = Worker("codex", None, self.history, run_id="next")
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
