"""Initialize the worker's private Codex home without transferring refresh credentials."""

import json
import os
from pathlib import Path


def seed(source: Path, home: Path):
    auth = json.loads(source.read_bytes())
    tokens = auth.get("tokens")
    keys = ("id_token", "access_token", "account_id")
    if not isinstance(tokens, dict) or not all(isinstance(tokens.get(k), str) and tokens[k] for k in keys):
        raise SystemExit("Codex auth.json must contain a ChatGPT login")
    output = home / "auth.json"
    output.write_text(json.dumps({
        "auth_mode": "chatgpt",
        "tokens": {**{key: tokens[key] for key in keys}, "refresh_token": ""},
        "last_refresh": auth.get("last_refresh"),
    }))
    output.chmod(0o600)
    os.chown(output, 1000, 1000)
    os.chown(home, 1000, 1000)


if __name__ == "__main__":
    seed(Path("/source/auth.json"), Path("/codex"))
