import asyncio
import unittest

from agenty_worker.inputs import Inputs, UnknownRequest


class InputTests(unittest.IsolatedAsyncioTestCase):
    async def test_invalid_answer_keeps_question_open(self):
        events = []
        waiting = []
        inputs = Inputs(lambda kind, data: events.append((kind, data)), waiting.append)
        task = asyncio.create_task(inputs.ask(1, "questions", {"questions": [{"id": "q"}]}))
        await asyncio.sleep(0)
        request_id = inputs.requests()[0]["id"]
        with self.assertRaises(ValueError):
            inputs.answer(request_id, {"answers": {"q": "wrong type"}})
        self.assertFalse(task.done())
        inputs.answer(request_id, {"answers": {"q": ["selected"], "unknown": ["ignored"]}})
        self.assertEqual(await task, {"answers": {"q": ["selected"]}})
        self.assertEqual(waiting, [True, False])
        self.assertEqual([kind for kind, _ in events], ["input.requested", "input.resolved"])
        with self.assertRaises(UnknownRequest):
            inputs.answer(request_id, {})

    async def test_only_the_matching_turn_is_cancelled(self):
        waiting = []
        inputs = Inputs(lambda *_: None, waiting.append)
        first = asyncio.create_task(inputs.ask(1, "approval", {}))
        second = asyncio.create_task(inputs.ask(2, "approval", {}))
        await asyncio.sleep(0)
        inputs.cancel_turn(1)
        with self.assertRaises(asyncio.CancelledError):
            await first
        self.assertTrue(waiting[-1])
        request, = inputs.requests()
        with self.assertRaises(ValueError):
            inputs.answer(request["id"], {"allow": 1})
        inputs.answer(request["id"], {"allow": False})
        self.assertEqual(await second, {"allow": False})
        self.assertFalse(waiting[-1])
