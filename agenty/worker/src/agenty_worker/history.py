import asyncio
import json
from pathlib import Path
import sqlite3


DELTA_BATCH_SIZE = 64


def guarded(operation):
    """A failed read or deferred flush is just as fatal as a failed append."""
    def checked(self, *args, **kwargs):
        try:
            return operation(self, *args, **kwargs)
        except Exception:
            if self.on_failure:
                self.on_failure()
            raise
    return checked


class History:
    on_failure = None

    @guarded
    def turn(self, turn_id):
        return self.db.execute("SELECT id, prompt, status FROM turns WHERE id = ?", (turn_id,)).fetchone()

    def __init__(self, path):
        path = Path(path).expanduser()
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        self._chunks = []
        self._pending_turn = None
        self._flush_timer = None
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
        columns = {row["name"] for row in self.db.execute("PRAGMA table_info(turns)")}
        if "run_id" not in columns:
            self.db.execute("ALTER TABLE turns ADD COLUMN run_id TEXT NOT NULL DEFAULT ''")
        if "request_key" not in columns:
            self.db.execute("ALTER TABLE turns ADD COLUMN request_key TEXT")
        if "failure" not in columns:
            self.db.execute("ALTER TABLE turns ADD COLUMN failure TEXT")
        if "partial" not in columns:
            self.db.execute("ALTER TABLE turns ADD COLUMN partial TEXT")
        self.db.execute("CREATE UNIQUE INDEX IF NOT EXISTS turns_key ON turns(request_key)")
        self.db.execute("CREATE INDEX IF NOT EXISTS turns_run ON turns(run_id)")
        with self.db:
            self.db.execute("UPDATE turns SET status = 'interrupted', partial = NULLIF(reply, ''), reply = '' WHERE status = 'running'")
            self.db.execute("UPDATE requests SET status = 'cancelled' WHERE status = 'pending'")
            # At most one batch minus one delta has reached clients without
            # being committed. Skip the entire range, including the replay gap.
            self.db.execute("UPDATE stream SET event_id = event_id + ? WHERE event_id > 0", (DELTA_BATCH_SIZE,))
        self.event_id = self.db.execute("SELECT event_id FROM stream WHERE id = 1").fetchone()[0]

    def last_turn_id(self):
        return self.db.execute("SELECT COALESCE(MAX(id), 0) FROM turns").fetchone()[0]

    @guarded
    def turn_for_key(self, key):
        return self.db.execute("SELECT id, prompt, status FROM turns WHERE request_key = ?", (key,)).fetchone()

    @guarded
    def turn_for_run(self, run_id):
        return self.db.execute("SELECT id, prompt FROM turns WHERE run_id = ? LIMIT 1", (run_id,)).fetchone()

    @guarded
    def flush(self):
        if self._flush_timer is not None:
            self._flush_timer.cancel()
            self._flush_timer = None
        if not self._chunks:
            return
        with self.db:
            self.db.execute("UPDATE turns SET reply = reply || ? WHERE id = ?",
                            ("".join(self._chunks), self._pending_turn))
            self.db.execute("UPDATE stream SET event_id = ? WHERE id = 1", (self.event_id,))
        self._chunks.clear()

    @guarded
    def record(self, event_id, kind, data, *, request_key=None):
        turn_id = data.get("turn_id")
        if kind == "text.delta" and turn_id is not None:
            if self._pending_turn != turn_id:
                self.flush()
                self._pending_turn = turn_id
            self._chunks.append(data["text"])
            self.event_id = event_id
            if len(self._chunks) >= DELTA_BATCH_SIZE:
                self.flush()
            elif self._flush_timer is None:
                try:
                    loop = asyncio.get_running_loop()
                except RuntimeError:
                    self.flush()
                else:
                    self._flush_timer = loop.call_later(0.2, self.flush)
            return
        self.flush()
        with self.db:
            if kind == "turn.started":
                self.db.execute("INSERT INTO turns (id, prompt, run_id, request_key) VALUES (?, ?, ?, ?)",
                                (turn_id, data["text"], data.get("run_id", ""), request_key))
            elif kind == "turn.completed":
                answer = data.get("result") if data["status"] == "completed" else None
                self.db.execute(
                    """UPDATE turns SET status = ?, failure = ?,
                       partial = CASE WHEN ? THEN NULLIF(reply, '') END,
                       reply = COALESCE(?, '') WHERE id = ?""",
                    (data["status"], data.get("failure"), not answer, answer, turn_id),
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

    @guarded
    def snapshot(self):
        self.flush()
        messages = []
        for turn in self.db.execute("SELECT * FROM turns ORDER BY id"):
            common = {"run_id": turn["run_id"], "turn_id": turn["id"], "started_at": turn["started_at"]}
            messages.append({**common, "id": f"{turn['id']}:user", "role": "user", "text": turn["prompt"]})
            messages.append({
                **common, "id": f"{turn['id']}:assistant", "role": "assistant", "text": turn["reply"],
                "status": turn["status"],
                **({"failure": turn["failure"]} if turn["failure"] else {}),
                **({"partial_text": turn["partial"]} if turn["partial"] else {}),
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
        try:
            self.flush()
        finally:
            self.db.close()
