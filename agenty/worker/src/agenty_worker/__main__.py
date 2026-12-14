"""Configure a single worker process and report its terminal outcome."""

import os
from pathlib import Path

from aiohttp import web

from .agents import PROVIDERS
from .history import History
from .server import create_app
from .worker import Worker


def main():
    provider = os.environ.get("AGENT_PROVIDER")
    token = os.environ.pop("WORKER_TOKEN", "")
    if provider not in PROVIDERS:
        raise SystemExit(f"Set AGENT_PROVIDER to one of: {', '.join(PROVIDERS)}")
    if not token and os.environ.get("WORKER_ALLOW_UNAUTHENTICATED") != "true":
        raise SystemExit("Set WORKER_TOKEN to the shared worker API token")
    history_path = os.environ.get("WORKER_HISTORY_PATH", Path.home() / ".local/state/agenty/history.sqlite3")
    state_dir = Path(os.environ["WORKER_STATE_DIR"]).resolve() if "WORKER_STATE_DIR" in os.environ else None
    if state_dir is not None:
        workspace = state_dir / "workspace"
        workspace.mkdir(mode=0o700, exist_ok=True)
        os.chdir(workspace)
        PROVIDERS[provider].prepare_state(state_dir)
    worker = Worker(
        provider, os.environ.get("AGENT_MODEL"), History(history_path),
        state_dir=state_dir, one_shot=os.environ.get("WORKER_MODE") == "one-shot",
        policy=os.environ.get("WORKER_POLICY"), run_id=os.environ.get("WORKER_RUN_ID", ""),
    )
    web.run_app(
        create_app(worker, token), host="0.0.0.0", port=int(os.environ.get("WORKER_PORT", "8080")),
        shutdown_timeout=3,
    )
    if worker.outcome is not None:
        termination_log = Path("/dev/termination-log")
        if termination_log.exists():
            # A clean exit gives the controller independent evidence of
            # the last turn, even if its final HTTP report never arrived.
            termination_log.write_text(f"{worker.outcome}\n{worker.reports.previous_turn_id}")


if __name__ == "__main__":
    main()
