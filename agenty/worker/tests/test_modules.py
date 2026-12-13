import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from agenty_worker.agents import PROVIDERS
from agenty_worker.events import CursorExpired, EventStream
from agenty_worker.history import History


class ModuleTests(unittest.TestCase):
    def test_provider_state_is_scoped_to_the_selected_adapter(self):
        with TemporaryDirectory() as root, patch.dict(os.environ, clear=True):
            state = Path(root).resolve()
            PROVIDERS["claude"].prepare_state(state)
            self.assertEqual(Path(os.environ.pop("CLAUDE_CONFIG_DIR")), state / "claude")
            home = state / "private"
            home.mkdir()
            os.environ["CODEX_HOME"] = str(home)
            for _ in range(2):
                PROVIDERS["codex"].prepare_state(state)
            self.assertEqual((home / "sessions").resolve(), state / "codex-sessions")
            self.assertNotIn("CLAUDE_CONFIG_DIR", os.environ)

    def test_snapshot_then_replay_then_live(self):
        with TemporaryDirectory() as root:
            history = History(Path(root) / "history.db")
            try:
                stream = EventStream(history)
                stream.publish("session.ready", {})
                cursor = history.snapshot()["through_event_id"]
                stream.publish("turn.started", {"turn_id": 2, "text": "prompt"})
                replay, queue = stream.subscribe(cursor)
                self.assertEqual(len(replay), 1)
                self.assertIn(b"event: turn.started", replay[0])
                stream.publish("turn.completed", {"turn_id": 2, "status": "completed", "result": "reply"})
                self.assertIn(b"event: turn.completed", queue.get_nowait())
                with self.assertRaises(CursorExpired):
                    stream.subscribe(history.event_id + 1)
                stream.close()
                self.assertIsNone(queue.get_nowait())
            finally:
                history.close()
