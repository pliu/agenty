# Agenty worker

Each agent worker hosts one live Claude Code or Codex session. Run `make worker_push` from the repo root to build locally as `localhost:5001/agenty-worker:dev` and publish a build tag derived from the image ID. Set `WORKER_TAG` to change the local tag and `REGISTRY_PORT` to use a different local registry port. Publishing alone leaves the installed release unchanged.

See the [worker modules](../docs/MODULES.md#worker), [provider extension guide](../docs/MODULES.md#add-an-agent) and [local test commands](../docs/MODULES.md#local-verification) for development.

## Configuration

The image starts `python -I -m agenty_worker` by default. Configure the worker pod with these settings.

| Setting | Value |
| --- | --- |
| `AGENT_PROVIDER` | `claude` or `codex` |
| `AGENT_MODEL` | Optional provider model override |
| `WORKER_TOKEN` | Shared token for direct worker API access |
| `WORKER_ALLOW_UNAUTHENTICATED` | Set to `true` only for trusted local use without a worker token |
| `WORKER_POD_UID` | Required pod identity for history writes and requests carrying `Agenty-Worker-UID` |
| `WORKER_PORT` | HTTP port, defaults to `8080` |
| `WORKER_RUN_ID` | Required coordinator-generated ID shared by turns during this worker lifetime |
| `WORKER_METRICS_URL` | Optional internal URL for best-effort usage reports. |
| `WORKER_POLICY` | [`ask` or `bypass`](#tool-policies) |
| `WORKER_MODE` | `interactive` (default) or `one-shot` |
| `WORKER_STATE_DIR` | Session PVC mount. The coordinator uses `/state` for the workspace and provider state. |
| `WORKER_HISTORY_URL` | Required internal coordinator API endpoint for saving turns. |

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

Keep this endpoint internal. Workers require `WORKER_TOKEN` unless `WORKER_ALLOW_UNAUTHENTICATED=true`. When a token is set, send `Authorization: Bearer <worker token>` on every request except the health check. The [coordinator proxy](../orchestrator/README.md#session-api) strips browser authorization and cookies.

| Method and path | Purpose |
| --- | --- |
| `GET /healthz` | Returns `200` once the agent process is ready, or `503` otherwise |
| `GET /events` | Server-sent events. Open with `?after=<cursor>` and reconnect with `Last-Event-ID` |
| `GET /messages` | Returns the live checkpoint with `requests`, `last_admitted`, `turn_id` and `through_event_id`. |
| `POST /messages` | Send `{"text":"..."}`. An accepted message returns `202` and a positive integer `turn_id`. Blank text or an embedded NUL returns `400`. A new prompt during an active turn returns `409`. JSON bodies over 1 MiB return `413`. |
| `GET /requests` | Lists pending approvals and questions |
| `POST /requests/{id}` | Replies with `{"allow":true}` or `{"answers":{"<question id>":["<answer>"]}}` |
| `POST /interrupt` | Send `{"run_id":"…","turn_id":7}` for the visible turn. A stale target or explicit provider refusal returns 409. |

Set a unique `Idempotency-Key` of up to 128 bytes per interactive turn. Retry the same key and text to recover a receipt. A running receipt requires the worker to have accepted that turn. A replacement reports an unfinished turn from the previous run as interrupted. The optional `Agenty-Run-ID` header prevents new work from reaching a replacement run.

`POST /messages` returns a JSON `code` and `message` for HTTP 409 responses. The [shared contract](../contracts/worker.json) lists these codes.

| Code | Meaning |
| --- | --- |
| `worker_unavailable` | The agent cannot accept a turn yet. Retry with the same key after `Retry-After`. |
| `identity_mismatch` | The pod UID changed. Refresh the endpoint before retrying. |
| `run_changed` | The supplied run ID does not match this worker. Refresh session state. |
| `turn_conflict` | The key was reused for different text or a one-shot run already has a turn. |
| `turn_ended` | A previous turn failed, was interrupted or was cancelled. Check `turn_id`, `status` and history before submitting a new turn. |

A one-shot worker starts a 90-second idle timer and suspends it during admission. The coordinator reports a delivery failure if the worker exits idle with a pending prompt. For coordinator retries, see [one-shot dispatch](../docs/ARCHITECTURE.md#one-shot-dispatch).

### Stream a conversation

1. Load `GET /api/sessions/{id}/messages` through the coordinator and render the snapshot. Stop here for a stopped or failed session.
2. Open `/api/sessions/{id}/events?after=<through_event_id>`. Use `turn_id` to match live text and approvals to the transcript.
3. Reload the snapshot and reconnect with its new cursor if you receive `snapshot.required`, a successful `turn.completed` without a `result` field, or a `409` after cursor expiry or worker replacement.

Intermediate text travels as `text.delta` events. The worker splits oversized text into smaller events and marks oversized tool events as `truncated`. Deltas are available only on the live stream and in its bounded replay buffer. A snapshot cannot restore them after replay expires. Treat event IDs as opaque strings. Each worker process starts a new stream.

## Worker termination

An unacknowledged provider start can leave delivery uncertain. The worker retires in that case. A matching Codex start event confirms acceptance even if the RPC reply is late. Late delivery errors stay with the original turn. If the provider fails to acknowledge an interrupt while the turn is still active, the worker retires the connection and returns HTTP 503. Codex RPCs have a single 30-second deadline covering the write and reply. The worker never automatically repeats an uncertain provider request. The termination message records the outcome. A one-shot worker that accepted a prompt adds a second line, `admitted=<turn_id>`, so the controller can recover the receipt if the HTTP response was lost.

## Transcript storage

The worker waits for the coordinator to acknowledge each prompt and final outcome. During graceful shutdown it waits for any pending final write. An unfinished turn without a result is recorded as interrupted. Provider answers containing NUL use the replacement character (`U+FFFD`) in storage and the final event.

A temporary receipt lookup failure returns `503` and leaves the active turn running. An uncertain history write or a confirmed change of worker identity retires the worker.

Only the coordinator serves saved messages. `WORKER_STATE_DIR` holds the workspace and native provider state used to resume the agent. See [restart behavior](../docs/ARCHITECTURE.md#what-survives-a-restart).
