# Agenty worker

Each agent worker hosts one live Claude Code or Codex session. Run `make worker_push` from the repo root to build locally as `localhost:5001/agenty-worker:dev` and publish a build tag derived from the image ID. Set `WORKER_TAG` to change the local tag and `REGISTRY_PORT` to use a different local registry port. Publishing alone leaves the installed release unchanged.

See the [worker modules](../docs/MODULES.md#worker), [provider extension guide](../docs/MODULES.md#add-an-agent) and [local test commands](../docs/MODULES.md#local-verification) for development.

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
| `WORKER_POLICY` | [`ask` or `bypass`](#tool-policies) |
| `WORKER_MODE` | `interactive` (default) or `one-shot` |
| `WORKER_STATE_DIR` | Session PVC mount. The coordinator uses `/state` for the workspace and provider state. |
| `WORKER_HISTORY_PATH` | SQLite file, defaults to `~/.local/state/agenty/history.sqlite3` in the worker's home |

The [image](Dockerfile) runs as a non-root user in `/workspace`. Set the pod's `workingDir` to use another checkout. If `WORKER_STATE_DIR` is set, the worker changes to `$WORKER_STATE_DIR/workspace` on startup.

The image installs the latest Claude Code and Codex CLI releases from npm. The offline [build check](src/agenty_worker/smoke.py) checks Claude CLI flags, constructs the SDK client, performs a Codex app-server handshake and records the installed versions in `/workspace/cli-versions.json`. The Claude Python SDK uses `claude` from `PATH` when available and can fall back to the binary bundled with its platform wheel. Supply [credentials](../README.md#credentials) at runtime.

## Tool policies

See [session modes](../README.md#use-a-session) for the defaults. Only one-shot workers accept `bypass`.

| Policy | Claude permission mode | Codex sandbox and approvals | Worker behavior |
| --- | --- | --- | --- |
| `ask` (Ask me) | `default` | `workspace-write`, `on-request` | Sends `input.requested` with a request ID and a `kind` of `approval` or `question`. |
| `bypass` (Bypass permissions) | `bypassPermissions` | `danger-full-access`, `never` | Runs tools without asking for approval. Codex disables its command sandbox. |

The adapters configure the equivalent of Claude Code’s `--dangerously-skip-permissions` through the Python SDK and Codex’s `--dangerously-bypass-approvals-and-sandbox` through the app server on thread start and resume. The container still runs as the same non-root user with the same mounts and network access.

## Worker API

Keep this endpoint internal. Standalone workers require `WORKER_TOKEN` unless `WORKER_ALLOW_UNAUTHENTICATED=true`. When a token is set, send `Authorization: Bearer <worker token>` on every request except the health check. The [coordinator proxy](../orchestrator/README.md#session-api) strips browser authorization and cookies.

| Method and path | Purpose |
| --- | --- |
| `GET /healthz` | Returns `200` once the agent process is ready, or `503` otherwise |
| `GET /session` | Returns the selected provider and current state |
| `GET /events` | Server-sent events. Open with `?after=<cursor>` and reconnect with `Last-Event-ID` |
| `GET /messages` | Returns `messages`, approval and question `requests`, and the snapshot's `through_event_id` |
| `POST /messages` | Starts a turn with `{"text":"..."}` and returns its `turn_id`. Returns `409` while a turn is active and `413` for JSON bodies over 1 MiB |
| `GET /requests` | Lists pending approvals and questions |
| `POST /requests/{id}` | Replies with `{"allow":true}` or `{"answers":{"<question id>":["<answer>"]}}` |
| `POST /interrupt` | Send `{"run_id":"…","turn_id":7}` for the visible turn. A stale target or explicit provider refusal returns 409. Standalone workers without a run ID accept just `turn_id`. |

Set a unique `Idempotency-Key` of up to 128 bytes per interactive turn. Retrying the same key and text returns the original receipt, including after restart. The optional `Agenty-Run-ID` header prevents new work from reaching a replacement run.

`POST /messages` returns a JSON `code` and `message` for HTTP 409 responses. The [shared contract](../contracts/worker.json) lists these codes.

| Code | Meaning |
| --- | --- |
| `worker_unavailable` | The agent cannot accept a turn yet. Retry with the same key after `Retry-After`. |
| `identity_mismatch` | The pod UID changed. Refresh the endpoint before retrying. |
| `run_changed` | The supplied run ID does not match this worker. Refresh session state. |
| `turn_conflict` | The key was reused for different text or a one-shot run already has a turn. |
| `turn_ended` | A previous turn failed, was interrupted or was cancelled. Check `turn_id`, `status` and history before submitting a new turn. |

A one-shot worker waits up to 90 seconds for its first prompt. The coordinator reports a delivery failure if the worker exits idle with a pending prompt. For coordinator retries, see [one-shot dispatch](../docs/ARCHITECTURE.md#one-shot-dispatch).

### Stream a conversation

1. Load `GET /messages` and render the snapshot.
2. Open `/events?after=<through_event_id>`. Use `turn_id` to match live text and approvals to the transcript.
3. Reload the snapshot and reconnect with its new cursor if an oversized event triggers `snapshot.required` or the stream returns `409` after cursor expiry or worker replacement.

## Worker termination

A provider transport timeout or persistent history failure retires the worker. Codex RPCs have a single 30-second deadline covering the write and reply. The worker never automatically repeats an uncertain provider request. The termination message records the outcome. A one-shot worker that accepted a prompt adds a second line, `admitted=<turn_id>`, so the controller can recover the receipt if the HTTP response was lost.

## Transcript storage

For standalone persistence, mount a writable volume and set `WORKER_HISTORY_PATH` to a file inside it, such as `/state/history.sqlite3`. Use one worker per database. The worker creates the current SQLite schema on first use. After an incompatible schema change, start with a fresh session volume. To resume the provider conversation, also preserve its files under `WORKER_STATE_DIR`.

The worker saves prompts, interactive retry keys and approval responses immediately. The transcript stores a safe `failure` category for failed turns. Failed or interrupted turns retain streamed output in `partial_text` and omit provider errors from the answer. Large tool events send a `truncated` marker. If the provider fails to acknowledge an interrupt and the same turn is still active, the worker retires the connection and returns HTTP 503. The browser displays terminal notices and final responses. Event IDs may jump on restart so that stale clients reload their snapshots. It batches streamed text for up to 200 ms or 64 chunks. Snapshots, completion and shutdown flush pending text. See [restart behavior](../docs/ARCHITECTURE.md#what-survives-a-restart) for the lifetime of each kind of state.
