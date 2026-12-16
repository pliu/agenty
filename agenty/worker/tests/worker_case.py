import unittest

from agenty_worker.history import MemoryHistory
from agenty_worker.worker import Worker


class WorkerCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.history = MemoryHistory()
        self.worker = Worker("claude", None, self.history)
