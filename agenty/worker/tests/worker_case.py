import unittest

from agenty_worker.history import TurnConflict
from agenty_worker.worker import Worker


class FakeHistory:
    """Stub admission receipts and capture writes for assertions."""

    def __init__(self):
        self.turns = {}

    async def admit(self, run_id, text, key, lookup_only):
        for tid, turn in self.turns.items():
            if key and turn["key"] == key:
                if turn["prompt"] != text:
                    raise TurnConflict
                return dict(turn_id=tid, status=turn["status"], dispatch=False)
        if lookup_only:
            return dict(turn_id=0)
        tid = len(self.turns) + 1
        self.turns[tid] = dict(key=key, prompt=text, run_id=run_id, status="running")
        return dict(turn_id=tid, dispatch=True)

    async def finish(self, run_id, turn_id, result):
        self.turns[turn_id].update(result)


class WorkerCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.history = FakeHistory()
        self.worker = Worker("claude", None, self.history)
