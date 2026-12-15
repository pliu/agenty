import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import call, patch

from agenty_worker.seed_codex import seed


class SeedTests(unittest.TestCase):
    @patch("agenty_worker.seed_codex.os.chown")
    def test_private_access_only_copy(self, chown):
        with TemporaryDirectory() as directory:
            home = Path(directory)
            source, output = home / "source", home / "auth.json"
            required = {"account_id": "id", "access_token": "access", "id_token": "identity"}
            for missing in required:
                source.write_text(json.dumps({"tokens": {**required, missing: ""}}))
                with self.assertRaises(SystemExit):
                    seed(source, home)
                self.assertFalse(output.exists())

            source.write_text(json.dumps({"tokens": {**required, "refresh_token": "secret", "extra": "ignored"}}))
            seed(source, home)
            self.assertEqual(json.loads(output.read_text())["tokens"], {**required, "refresh_token": ""})
            self.assertEqual(output.stat().st_mode & 0o777, 0o600)
            self.assertEqual(chown.call_args_list, [call(output, 1000, 1000), call(home, 1000, 1000)])
