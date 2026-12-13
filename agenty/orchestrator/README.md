# Agenty coordinator

The coordinator runs interactive and one-shot Claude Code or Codex sessions. Envoy serves the browser UI at `/agenty/` and the session API at `/api/sessions`. Worker pods stay internal.

See the [architecture](../../ARCHITECTURE.md) for the session lifecycle and the [module guide](../MODULES.md#coordinator) for package responsibilities and local tests.

## Install in kind

1. Put your Claude credential in the Git-ignored file `agenty/worker/claude-credential`. Helm reads the file and creates a Kubernetes Secret. The chart maps a Claude Code OAuth token to `CLAUDE_CODE_OAUTH_TOKEN` and an API key to `ANTHROPIC_API_KEY`. Helm release metadata also contains the supplied value.
2. For Codex, sign in with file-based credentials in the directory selected by `CODEX_HOST_DIR` (defaults to `~/.codex`). Kind mounts it at `/mnt/codex` when it creates the worker node. If your existing cluster was created without this mount, create a new kind cluster with a free HTTP port or recreate that cluster.
3. Run `make coordinator_install` from the repository root. Open the printed URL and create a Claude or Codex session. Use this unauthenticated deployment only in your local development cluster.

```sh
make coordinator_install
```

Only Claude workers receive the Claude credential. The coordinator passes a Secret reference to Kubernetes. For Codex, a setup container mounts only `auth.json` from the node and seeds a private, memory-backed `CODEX_HOME` with the current access credential. Renew the host login when the token expires, then start a new Codex worker. Worker sessions and configuration stay separate from your Mac's Codex profile.

The chart is in `helm/`. It exposes image, Gateway listener, Codex node path, and coordinator PVC settings in `helm/values.yaml`. You can use an existing state PVC by setting `storage.existingClaim`.

Use `worker.storageSize` (default `1Gi`) for new session claims, `worker.startupTimeout` (default `3m`) for startup, and `worker.resources.requests` and `worker.resources.limits` for CPU and memory.

## Sessions

- **Interactive** starts a worker that stays running between turns. If the pod exits or disappears, the coordinator starts a replacement on the same session volume. Stop it to release the pod and cancel automatic recovery. Start it again to resume.
- **One-shot** starts idle. Sending a prompt starts a worker for one turn. The worker saves the result and exits, then the coordinator removes the pod. Subsequent prompts resume the same session.

A run represents one worker lifetime. An interactive run can contain several turns. Each one-shot submission creates a run with one turn. The session's `state` tracks the worker lifecycle and `run.status` tracks the current or most recent outcome. A session can have one active run. The API reports `desired_state` as `running`, `stopped`, or `deleted`.

During `recovering`, the coordinator waits for the previous interactive pod to disappear and records its run as interrupted. It starts a new run without replaying any prompt. Repeated crashes back off for up to one minute. An interrupted one-shot job waits for a new submission. Missing or replaced volumes and worker identity conflicts require intervention.

Choose tool approvals independently of mode. The defaults are `ask` for interactive and `unattended` for one-shot. A one-shot run with `ask` can wait for answers in the UI. Unattended workers decline additional approval requests.

The listing shows each session's title and status even when the pod is down. Agenty derives a short title from the first prompt, and users can rename it. The transcript is served by the worker while it is running.

By default each session gets a 1 GiB PVC on its first start using the cluster's default StorageClass. The worker stores its transcript, workspace, and provider conversation state on that claim. Stop retains the claim. Delete removes the pod, the claim, and the session record. Workers created before this change still have their original ephemeral storage until replaced. Their old transcripts are lost when those pods are removed.

| Method and path | Action |
| --- | --- |
| `GET /api/providers` | List configured provider IDs and display names. Registration does not check credential validity. |
| `POST /api/sessions` | Create a session with `provider`, optional `model`, `title` and `policy`, and `mode` (`interactive` by default or `one-shot`). Supply an `Idempotency-Key` to retry session creation. |
| `GET /api/sessions` | List session titles, modes, and statuses. |
| `GET /api/sessions/events` | Subscribe to server-sent events. Each connection receives a `snapshot` followed by `session` updates and `removed` IDs. |
| `POST /api/sessions/{id}/runs` | Submit `{"text":"..."}` to an idle one-shot session with an `Idempotency-Key` header. Returns HTTP 202 and the run after durable acceptance. |
| `GET /api/sessions/{id}/runs` | List run metadata and outcomes, newest first. |
| `GET /api/sessions/{id}` | Get the session and its latest run. Wait for `ready` before sending interactive messages. |
| `PATCH /api/sessions/{id}` | Update the session's title. |
| `POST /api/sessions/{id}/start` | Restart an interactive session. Legacy clients that manually start a one-shot worker can still send its `run_id` in `Agenty-Run-ID` when posting a message. |
| `POST /api/sessions/{id}/stop` | Stop the worker and retain the PVC. The legacy `DELETE /api/sessions/{id}` route still stops the worker. |
| `POST /api/sessions/{id}/delete` | Permanently delete the session and its PVC. |
| `/api/sessions/{id}/messages`, `/events`, `/requests`, and `/interrupt` | Forward requests to the [worker API](../worker/README.md). |

## Submitting one-shot work

Use a new key for each prompt. Retrying the same key and text returns the original run even after completion. A changed prompt with the same key, or a new submission while another run is active, returns HTTP 409.

```sh
curl -X POST "http://127.0.0.1:8080/api/sessions/$SESSION_ID/runs" \
  -H "Idempotency-Key: example-1" -H "Content-Type: application/json" \
  -d '{"text":"Summarize the workspace"}'
```

Once the coordinator accepts the request, the browser can disconnect. The coordinator stores the pending prompt until the worker acknowledges the turn or the run ends. A worker recognizes repeated delivery by run ID and returns its original turn ID. The coordinator keeps a digest for checking retries, along with run metadata. A lost one-shot worker ends the run so the user can decide whether to retry.

## Coordinator storage

The coordinator uses the Go `session.Store` interface for session metadata. The entry point in [main.go](main.go) opens SQLite at `SESSION_DB` (default `/state/sessions.sqlite3`) and passes it to `session.New`. To add another backend, implement `session.Store` and wire it up at that entry point. The coordinator owns lifecycle transitions. Backends persist the session and run together and condition writes on the expected revision. Four reconciliation workers process distinct session IDs concurrently. A keyed queue serializes work for each session and backs off on transient errors. Startup and periodic recovery scans pick up missed work.
