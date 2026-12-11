# Agenty coordinator

The coordinator runs one interactive Claude Code or Codex worker pod per session. Envoy serves the browser UI at `/agenty/` and the session API at `/api/sessions`. Worker pods stay internal.

## Install in kind

1. Put your Claude credential in the Git-ignored file `agenty/worker/claude-credential`. Helm reads the file and creates a Kubernetes Secret. The chart maps a Claude Code OAuth token to `CLAUDE_CODE_OAUTH_TOKEN` and an API key to `ANTHROPIC_API_KEY`. Helm release metadata also contains the supplied value.
2. For Codex, sign in with file-based credentials in the directory selected by `CODEX_HOST_DIR` (defaults to `~/.codex`). Kind mounts it at `/mnt/codex` when it creates the worker node. If your existing cluster was created without this mount, create a new kind cluster with a free HTTP port or recreate that cluster.
3. Run `make coordinator_install` from the repository root. Open the printed URL and create a Claude or Codex session. Use this unauthenticated deployment only in your local development cluster.

```sh
make coordinator_install
```

Only Claude workers receive the Claude credential. The coordinator passes a Secret reference to Kubernetes. For Codex, a setup container mounts only `auth.json` from the node and seeds a private, memory-backed `CODEX_HOME` with the current access credential. Renew the host login when the token expires, then start a new Codex worker. Worker sessions and configuration stay separate from your Mac's Codex profile.

The chart is in `helm/`. It exposes image, Gateway listener, Codex node path, and coordinator PVC settings in `helm/values.yaml`. You can use an existing state PVC by setting `storage.existingClaim`.

## Sessions

| Method and path | Action |
| --- | --- |
| `POST /api/sessions` | Start a session with `{"provider":"codex"}` and an optional `model`. Supply an `Idempotency-Key` header to safely retry session creation. |
| `GET /api/sessions` | List sessions and pod status. |
| `GET /api/sessions/{id}` | Get one session. Wait for `ready` before sending messages. |
| `DELETE /api/sessions/{id}` | Stop the session and delete its worker pod. |
| `/api/sessions/{id}/messages`, `/events`, `/requests`, and `/interrupt` | Forward requests to the [worker API](../worker/README.md). |

The coordinator keeps session metadata on its PVC and reconnects to the same worker Pod UID after a restart. If the worker pod disappears, the coordinator marks the session failed. The live worker owns the transcript and replays events for recent cursors. The browser shows user prompts and completed replies alongside any pending approvals and questions. Stopping the worker releases its pod-local transcript and provider state.
