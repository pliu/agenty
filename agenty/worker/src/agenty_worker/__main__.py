"""Configure a single worker process and report its terminal outcome."""

import os
from pathlib import Path

from aiohttp import web

from .agents import PROVIDERS
from .history import History
from .metrics import Reporter
from .server import create_app
from .worker import Worker


def configure():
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
    run_id = os.getenv("WORKER_RUN_ID", "")
    pod_uid = os.getenv("WORKER_POD_UID")
    worker = Worker(
        provider, os.environ.get("AGENT_MODEL"), History(history_path),
        state_dir=state_dir, one_shot=os.environ.get("WORKER_MODE") == "one-shot",
        reporter=Reporter(os.getenv("WORKER_METRICS_URL"), run_id, pod_uid),
        policy=os.environ.get("WORKER_POLICY"), run_id=run_id,
    )
    return worker, token, pod_uid, int(os.environ.get("WORKER_PORT", "8080"))


def termination_message(worker):
    if worker is None:
        return "startup_failed"
    # The watermark spans the PVC. Only the third field proves admission
    # by this process, including when the HTTP acknowledgement was lost.
    watermark = max(worker.reports.previous_turn_id, worker.last_admitted)
    return f"{worker.outcome or 'interrupted'}\n{watermark}\n{worker.last_admitted}"


def main():
    worker = None
    try:
        worker, token, pod_uid, port = configure()
        web.run_app(create_app(worker, token, pod_uid=pod_uid), host="0.0.0.0", port=port, shutdown_timeout=3)
    finally:
        log = Path("/dev/termination-log")
        if log.exists():
            log.write_text(termination_message(worker))


if __name__ == "__main__":
    main()
