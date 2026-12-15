from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from agenty_worker.history import History
from agenty_worker.worker import Worker


class WorkerCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        state = TemporaryDirectory()
        self.addCleanup(state.cleanup)
        self.state_path = state.name
        self.history = History(Path(state.name) / "history.sqlite3")
        self.addCleanup(self.history.close)
        self.worker = Worker("claude", None, self.history)
