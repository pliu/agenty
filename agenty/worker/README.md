# Interactive worker

Each worker process hosts one live Claude Code or Codex session. Run `make worker_push` from the repo root to build and publish `localhost:5001/agenty-worker:dev`. Set `WORKER_TAG` to publish a different tag and `REGISTRY_PORT` to use a different local registry port.

The image starts `python /opt/agent-worker/server.py` by default. Configure the worker pod with these settings.

| Setting | Value |
| --- | --- |
| `AGENT_PROVIDER` | `claude` or `codex` |
| `AGENT_MODEL` | Optional provider model override |
| `WORKER_TOKEN` | Shared worker API bearer token, provided at runtime |
| `WORKER_PORT` | HTTP port, defaults to `8080` |
| `WORKER_HISTORY_PATH` | SQLite file, defaults to `~/.local/state/agenty/history.sqlite3` in the worker's home |

The container runs as a non-root user in `/workspace`. Set the pod's `workingDir` to the session checkout if it lives elsewhere. Provide the selected provider's credentials separately. The image installs the latest Claude Code and Codex CLI releases published to npm. The Claude Python SDK uses `claude` from `PATH` when available and can fall back to the binary bundled with its platform wheel.

## Worker API

Keep the worker endpoint internal. The orchestrator sends `Authorization: Bearer <worker token>` on each request except the health check.

For the local coordinator deployment, `WORKER_ALLOW_UNAUTHENTICATED=true` lets the worker start without `WORKER_TOKEN`. If a token is set, requests still require it.

| Method and path | Purpose |
| --- | --- |
| `GET /healthz` | Returns `200` once the agent process is ready, or `503` otherwise |
| `GET /session` | Returns the selected provider and current state |
| `GET /events` | Server-sent events. Open with `?after=<cursor>` and reconnect with `Last-Event-ID` |
| `GET /messages` | Returns `messages`, approval and question `requests`, and the snapshot's `through_event_id` |
| `POST /messages` | Starts a turn with `{"text":"..."}` and returns its `turn_id`. Returns `409` while a turn is active |
| `GET /requests` | Lists pending approvals and questions |
| `POST /requests/{id}` | Replies with `{"allow":true}` or `{"answers":{"<question id>":["<answer>"]}}` |
| `POST /interrupt` | Interrupts the active turn |

Claude starts in `default` permission mode. Codex starts with `workspace-write` and `on-request` approvals. Provider approval and question events arrive as `input.requested` with a request ID and a `kind` of `approval` or `question`.

Load `GET /messages` when opening a chat, render its snapshot, then open `/events?after=<through_event_id>`. Use `turn_id` to match live text and approvals to the transcript. If the stream returns `409` after an older cursor expires or the worker is replaced, reload the snapshot and use its new cursor.

To keep chat history across pod replacement, mount a writable PVC directory and set `WORKER_HISTORY_PATH` to a file inside it, such as `/state/history.sqlite3`. Use one worker at a time per database. The worker saves prompts, assistant text as it streams, and approval and question responses. On restart, unfinished turns are marked interrupted and pending requests are cancelled. The replay buffer lives in memory. Restoring the transcript shows earlier messages, while resuming the underlying agent conversation requires provider session state.

## Add a provider

Implement `Agent` from `agents/base.py` in a new module under `agents/` and register it in `agents/__init__.py`. Keep the provider session open in `run()`, accept a new turn in `send()`, and cancel active work in `interrupt()`. Use the host to signal readiness and turn completion, emit stream events, and await approval or question replies. The worker handles HTTP, event replay, and transcript storage.
