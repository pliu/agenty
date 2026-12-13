# Agent worker

Each worker process hosts one live Claude Code or Codex session. Run `make worker_push` from the repo root to build and publish `localhost:5001/agenty-worker:dev`. Set `WORKER_TAG` to publish a different tag and `REGISTRY_PORT` to use a different local registry port.

See the [architecture](../../ARCHITECTURE.md) for persistence and recovery, and the [module guide](../MODULES.md#worker) for code organization and test commands.

## Development

The [Python package](src/agenty_worker) contains the server, worker lifecycle, event stream, history and agent adapters. [Tests](tests) run against the installed package. [pyproject.toml](pyproject.toml) declares the Python dependencies. The [Dockerfile](Dockerfile) also installs the Claude and Codex CLIs.

From `agenty/worker`, use Python 3.11 or newer to install an editable copy and run the tests without agent credentials.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -e .
.venv/bin/python -m unittest discover -s tests
```

## Configuration

The image starts `python -I -m agenty_worker` by default. Configure the worker pod with these settings.

| Setting | Value |
| --- | --- |
| `AGENT_PROVIDER` | `claude` or `codex` |
| `AGENT_MODEL` | Optional provider model override |
| `WORKER_TOKEN` | Shared bearer token for standalone workers |
| `WORKER_ALLOW_UNAUTHENTICATED` | Set to `true` only for trusted local use without a worker token |
| `WORKER_POD_UID` | Expected worker identity for requests carrying `Agenty-Worker-UID` |
| `WORKER_PORT` | HTTP port, defaults to `8080` |
| `WORKER_RUN_ID` | Coordinator-generated ID shared by turns during this worker lifetime |
| `WORKER_METRICS_URL` | Internal turn report URL supplied by the coordinator. Leave unset for standalone workers. |
| `WORKER_POLICY` | `ask` or `unattended`, independent of worker lifetime |
| `WORKER_MODE` | `interactive` (default) or `one-shot` |
| `WORKER_STATE_DIR` | Session PVC mount. The coordinator uses `/state` for the workspace and provider state. |
| `WORKER_HISTORY_PATH` | SQLite file, defaults to `~/.local/state/agenty/history.sqlite3` in the worker's home |

The container runs as a non-root user in `/workspace` by default. With a session PVC, the worker uses `$WORKER_STATE_DIR/workspace`. Set the pod's `workingDir` to the session checkout if it lives elsewhere. Provide the selected provider's credentials separately. The image installs the latest Claude Code and Codex CLI releases published to npm. The Claude Python SDK uses `claude` from `PATH` when available and can fall back to the binary bundled with its platform wheel.

## Worker API

Keep the worker endpoint internal. Standalone clients using `WORKER_TOKEN` must send `Authorization: Bearer <worker token>` on each request except the health check. The local coordinator sends the worker UID and strips browser authorization and cookies.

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

With `ask` (the interactive default), Claude starts in `default` permission mode. Codex starts with `workspace-write` and `on-request` approvals. Provider approval and question events arrive as `input.requested` with a request ID and a `kind` of `approval` or `question`.

With `unattended` (the one-shot default), Claude uses `acceptEdits` and Codex uses `workspace-write` with `never` approvals. The worker declines additional approval requests. A one-shot worker exits after one turn or after waiting 90 seconds for a prompt. When the coordinator sends the run ID in `Idempotency-Key`, the worker records it with the turn before sending the prompt to the agent. A repeated delivery with the same key and text returns the original receipt.

Load `GET /messages` when opening a chat, render its snapshot, then open `/events?after=<through_event_id>`. Use `turn_id` to match live text and approvals to the transcript. Reload the snapshot and reconnect on `snapshot.required` if the event exceeded the stream size limit. If the stream returns `409` after an older cursor expires or the worker is replaced, reload the snapshot and use its new cursor.

To keep chat history across pod replacement, mount a writable PVC directory and set `WORKER_HISTORY_PATH` to a file inside it, such as `/state/history.sqlite3`. Use one worker at a time per database. The worker batches streamed text for up to 200 ms or 64 chunks. Snapshots, completion, and shutdown flush pending text. Prompts and approval responses are persisted immediately. On restart, unfinished turns are marked interrupted and pending requests are cancelled. The replay buffer lives in memory. Restoring the transcript shows earlier messages, while resuming the underlying agent conversation requires provider session state.

## Add a provider

Implement [Agent](src/agenty_worker/agents/base.py) in a new module under [agents](src/agenty_worker/agents/) and register it in [PROVIDERS](src/agenty_worker/agents/__init__.py). Keep the provider session open in `run()`, accept a new turn in `send()`, and cancel active work in `interrupt()`. Use the host to signal readiness and turn completion, emit stream events, and await approval or question replies. The worker handles HTTP, event replay, and transcript storage.

Use `prepare_state(state_dir)` to initialize provider storage on the session volume. Register the provider in the coordinator as well. See [adding an agent](../MODULES.md#add-an-agent) for image and credential wiring.
