import json
from pathlib import Path
import sqlite3


class History:
    def __init__(self, path):
        path = Path(path).expanduser()
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode = WAL")
        self.db.execute("PRAGMA synchronous = NORMAL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS stream (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                event_id INTEGER NOT NULL
            );
            INSERT OR IGNORE INTO stream VALUES (1, 0);
            CREATE TABLE IF NOT EXISTS turns (
                id INTEGER PRIMARY KEY,
                prompt TEXT NOT NULL,
                reply TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'running',
                started_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
            );
            CREATE TABLE IF NOT EXISTS requests (
                id TEXT PRIMARY KEY,
                turn_id INTEGER,
                event_id INTEGER NOT NULL,
                details TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                response TEXT
            );
        """)
        with self.db:
            self.db.execute("UPDATE turns SET status = 'interrupted' WHERE status = 'running'")
            self.db.execute("UPDATE requests SET status = 'cancelled' WHERE status = 'pending'")
            # Leave a gap so clients with a pre-restart cursor reload the transcript.
            self.db.execute("UPDATE stream SET event_id = event_id + 1 WHERE event_id > 0")
        self.event_id = self.db.execute("SELECT event_id FROM stream WHERE id = 1").fetchone()[0]

    def record(self, event_id, kind, data):
        turn_id = data.get("turn_id")
        with self.db:
            if kind == "turn.started":
                self.db.execute("INSERT INTO turns (id, prompt) VALUES (?, ?)", (turn_id, data["text"]))
            elif kind == "text.delta" and turn_id is not None:
                self.db.execute("UPDATE turns SET reply = reply || ? WHERE id = ?", (data["text"], turn_id))
            elif kind == "turn.completed":
                self.db.execute(
                    "UPDATE turns SET status = ?, reply = CASE WHEN reply = '' THEN ? ELSE reply END WHERE id = ?",
                    (data["status"], data.get("result") or "", turn_id),
                )
            elif kind == "input.requested":
                self.db.execute(
                    "INSERT INTO requests (id, turn_id, event_id, details) VALUES (?, ?, ?, ?)",
                    (data["id"], turn_id, event_id, json.dumps(data)),
                )
            elif kind == "input.resolved":
                response = data.get("response")
                self.db.execute(
                    "UPDATE requests SET status = ?, response = ? WHERE id = ?",
                    (data["status"], json.dumps(response) if response is not None else None, data["id"]),
                )
            self.db.execute("UPDATE stream SET event_id = ? WHERE id = 1", (event_id,))
        self.event_id = event_id

    def snapshot(self):
        messages = []
        for turn in self.db.execute("SELECT * FROM turns ORDER BY id"):
            common = {"turn_id": turn["id"], "started_at": turn["started_at"]}
            messages.append({**common, "id": f"{turn['id']}:user", "role": "user", "text": turn["prompt"]})
            messages.append({
                **common, "id": f"{turn['id']}:assistant", "role": "assistant", "text": turn["reply"],
                "status": turn["status"],
            })
        requests = [
            {
                **json.loads(row["details"]), "status": row["status"],
                "response": json.loads(row["response"]) if row["response"] is not None else None,
            }
            for row in self.db.execute("SELECT * FROM requests ORDER BY event_id")
        ]
        return {"messages": messages, "requests": requests, "through_event_id": self.event_id}

    def close(self):
        self.db.close()
