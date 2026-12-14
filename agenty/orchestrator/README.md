# Agenty coordinator

See the [quick start](../README.md#quick-start) for credentials and installation, the [session lifecycle](../docs/ARCHITECTURE.md#session-lifecycle) for recovery, and the [module guide](../docs/MODULES.md#coordinator) for Go packages and tests.

## Helm configuration

The [chart](helm/) uses [these defaults](helm/values.yaml). When installing through Make, set `COORDINATOR_TAG` (default `dev`) and `COORDINATOR_NAMESPACE` (default `agenty`) to change the local build tag and release namespace. Make publishes a separate build tag derived from the image ID. For upgrades from a legacy `:dev` worker release it resolves the existing registry digest.

| Helm value | Purpose |
| --- | --- |
| `api.replicas`, `controller.replicas` | Scale HTTP traffic and [sharded reconciliation](../docs/SCALING.md) independently. |
| `image`, `worker.image` | Coordinator and [worker](../worker/README.md) image references. Make sets both to the images it publishes. |
| `gateway.name`, `gateway.namespace`, `gateway.listener` | Gateway and listener for the public HTTPRoute. |
| `worker.claudeAPIKey`, `worker.codexAuthPath` | Optional Claude credential and the node path to Codex `auth.json`. Leave the Claude key empty to omit the Secret and hide Claude. Set `worker.codexEnabled=false` to hide Codex. |
| `storage.size`, `storage.existingClaim` | Size of the PostgreSQL claim or name of an existing PostgreSQL claim. |
| `postgres.poolSize`, `postgres.maxConnections` | Per-process Go connection pool and PostgreSQL server limits. Budget one additional connection per listener. |
| `postgres.image`, `postgres.existingSecret` | PostgreSQL image and optional Secret with a `password` key. Reuse the matching password with an existing volume. |
| `worker.storageSize` | Size of each new session claim (default `1Gi`). |
| `worker.startupTimeout` | Time allowed for worker startup (default `3m`). |
| `worker.resources.requests`, `worker.resources.limits` | CPU and memory requests and limits for worker pods. |

The [Deployments](helm/templates/deployment.yaml) run the same binary with `--role=api` and `--role=controller`. The API Deployment and Service use the release name for Envoy and worker callbacks. The controller Deployment and its metrics Service add `-controller`. A combined process can use `--role=all` with the same Kubernetes identity and environment as a controller.

**Uninstalling the release** retains the PostgreSQL claim, password Secret and worker session claims. New worker pods have an owner reference to the API Service, so uninstalling the release or replacing that Service removes those pods. Stop workers created by older releases before uninstalling. Reinstall under the same name in the same namespace to recover the sessions. Interactive sessions whose target is still running may restart. Delete sessions before uninstalling to remove their workspaces. Destroying kind resets all in-cluster state.

The chart installs a single PostgreSQL 17 StatefulSet and generates its password once per release. PostgreSQL owns the state PVC. Coordinators use the internal Service and libpq environment variables. For local development set `DATABASE_URL` to a PostgreSQL URL. Startup initializes the schema. Use a fresh installation for the switch from SQLite. Existing SQLite files are not imported.

## Session API

Use the same origin as the browser UI. A session's `state` describes the observed worker lifecycle. `desired_state` is the target (`running`, `stopped` or `deleted`). `run.status` describes the current or most recent run. See [session cost](../docs/METRICS.md#session-cost) for the estimate fields.

| Method and path | Action |
| --- | --- |
| `GET /api/providers` | List configured provider IDs and display names. Registration does not check credential validity. |
| `POST /api/sessions` | Create a session with `provider`, optional `model`, `title` and [`policy`](../worker/README.md#tool-policies), and `mode` (`interactive` by default or `one-shot`). Supply an `Idempotency-Key` to retry session creation. |
| `GET /api/sessions` | List session titles, modes, and statuses. |
| `GET /api/sessions/events` | Subscribe to server-sent events. Each connection receives a `snapshot` followed by `session` updates and `removed` IDs. |
| `POST /api/sessions/{id}/runs` | Submit `{"text":"..."}` to an idle one-shot session with an `Idempotency-Key` header. Returns HTTP 202 and the run after durable acceptance. |
| `POST /api/sessions/{id}/history` | Request read-only history for a stopped session with a bound PVC. HTTP 202 returns the access deadline in `until`. |
| `GET /api/sessions/{id}/messages` | Fetch a worker snapshot. After a history request, retry HTTP 503 using `Retry-After` while the reader starts. |
| `GET /api/sessions/{id}/runs` | List run metadata and outcomes, newest first. |
| `GET /api/sessions/{id}` | Get the session and its latest run. Wait for `ready` before sending interactive messages. |
| `PATCH /api/sessions/{id}` | Update the session's title. |
| `POST /api/sessions/{id}/start` | Restart an interactive session. One-shot prompts use the runs endpoint. |
| `POST /api/sessions/{id}/stop` | Stop the worker and retain the PVC. The old `DELETE /api/sessions/{id}` stop alias now returns 405. Use the explicit stop or delete endpoint. |
| `POST /api/sessions/{id}/delete` | Permanently delete the session and its PVC. |

For live chat, prefix the [worker API](../worker/README.md#worker-api) paths `/messages`, `/events`, `/requests`, `/requests/{request}` and `/interrupt` with `/api/sessions/{id}`. For example, send decisions to `POST /api/sessions/{id}/requests/{request}`.

Interactive messages and one-shot submissions accept JSON bodies up to **1 MiB** (1,048,576 bytes), including field names and JSON escaping. The coordinator also checks the encoded worker request before queuing one-shot work. Oversized prompts return HTTP 413.

## Upgrading one-shot clients

Submit the prompt directly with `POST /api/sessions/{id}/runs`. Manual `/start` and `POST /messages` return 409 for one-shot sessions. Read `run.id` and `run.started_at` on the session, or `id` and `started_at` on the returned run. The old top-level `run_id` contained a pod UID and has been removed.

## Submitting one-shot work

Set `SESSION_ID` to an existing one-shot session ID. Use a new key for each prompt. Retrying the same key and text returns the original run even after completion. A changed prompt with the same key, or a new submission while another run is active, returns HTTP 409.

```sh
curl -X POST "http://127.0.0.1:8080/api/sessions/$SESSION_ID/runs" \
  -H "Idempotency-Key: example-1" -H "Content-Type: application/json" \
  -d '{"text":"Summarize the workspace"}'
```

After HTTP 202 the client can disconnect. When the session reaches `stopped`, request history and fetch the snapshot. Match the assistant message by `run_id` to retrieve the answer. Opening history does not start another agent turn. See [one-shot dispatch](../docs/ARCHITECTURE.md#one-shot-dispatch) for how the controller handles worker delivery and interruption.
