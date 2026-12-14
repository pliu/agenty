"""Serve a stopped session from a read-only mount, without starting an agent."""

import os
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory

from aiohttp import web

from .history import History


def read_snapshot(source):
    # Opening a WAL database may need a writable shared-memory file. Recover
    # the database and any outstanding WAL in private, disposable storage.
    with TemporaryDirectory() as directory:
        target = Path(directory) / "history.sqlite3"
        for suffix in ("", "-wal"):
            original = source.with_name(source.name + suffix)
            if original.is_symlink():
                raise ValueError("Unexpected history symlink")
            try:
                copyfile(original, target.with_name(target.name + suffix))
            except FileNotFoundError:
                if not suffix:
                    # Stop can win before the first worker initializes SQLite.
                    return {"through_event_id": 0, "messages": [], "requests": []}
        history = History(target)
        try:
            return history.snapshot()
        finally:
            history.close()


def create_reader(source, uid):
    snapshot = read_snapshot(source)

    async def health(_request):
        return web.Response()

    async def messages(request):
        if not uid or request.headers.get("Agenty-Worker-UID") != uid:
            raise web.HTTPConflict(headers={"Agenty-Identity-Mismatch": "true"})
        return web.json_response(snapshot, headers={"Cache-Control": "no-store"})

    app = web.Application()
    app.router.add_get("/healthz", health)
    app.router.add_get("/messages", messages)
    return app


if __name__ == "__main__":
    web.run_app(create_reader(Path("/state/history.sqlite3"), os.environ["WORKER_POD_UID"]),
                host="0.0.0.0", port=8080, shutdown_timeout=3)
