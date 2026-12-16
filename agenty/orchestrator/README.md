# Agenty coordinator

See the [quick start](../README.md#quick-start) for credentials and installation, the [session lifecycle](../docs/ARCHITECTURE.md#session-lifecycle) for recovery, and the [module guide](../docs/MODULES.md#coordinator) for Go packages and tests.

## Helm configuration

The [chart](helm/) uses [these defaults](helm/values.yaml). When installing through Make, set `COORDINATOR_TAG` (default `dev`) and `COORDINATOR_NAMESPACE` (default `agenty`) to change the local build tag and release namespace. Make publishes a separate build tag derived from the image ID. For upgrades from a legacy `:dev` worker release it resolves the existing registry digest.

| Helm value | Purpose |
| --- | --- |
| `auth` | [OIDC provider and client secret](../docs/AUTH.md) |
| `profiles`, `defaultProfile` | [AgentProfile resources and default launch ID](../docs/AUTH.md#managing-agent-profiles). |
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

The [Deployments](helm/templates/deployment.yaml) run the same binary with `--role=api` and `--role=controller`. The API Deployment and Service use the release name for Envoy and worker callbacks. The controller Deployment and its metrics Service add `-controller`. Each process requires one explicit role.

The [Go API types](api/v1alpha1/agentprofile_types.go) define the profile schema. Run `make generate_crds` from the repository root to rebuild [the CRD](helm/crds/agenty.local_agentprofiles.yaml) and Go deep-copy methods with [controller-gen](https://book.kubebuilder.io/reference/controller-gen.html). CI checks both generated files. Adding profile instances only requires values changes.

[Helm installs CRDs on first install](https://helm.sh/docs/chart_best_practices/custom_resource_definitions/) and leaves them in place on uninstall. Make applies the schema before every release. For direct Helm upgrades, run `kubectl apply --server-side -f agenty/orchestrator/helm/crds` and wait for `kubectl wait --for=condition=Established crd/agentprofiles.agenty.local` first.

**Uninstalling the release** retains both PostgreSQL claims, their password Secrets and worker session claims. Worker pods have an owner reference to the API Service, so uninstalling the release or replacing that Service removes those pods. Reinstall under the same name in the same namespace to recover the sessions. Interactive sessions whose target is still running may restart. Delete sessions before uninstalling to remove their workspaces. Destroying kind resets all in-cluster state.

The chart installs two PostgreSQL 17 StatefulSets. Each has a Service, password Secret and dedicated PVC. Configure the control instance with `postgres` and `storage` and the history instance with `history.postgres` and `history.storage`. The default claims request 1 GiB and 5 GiB respectively. When reusing storage, pair each `storage.existingClaim` with its matching `postgres.existingSecret`.

For local development set `DATABASE_URL` and `HISTORY_DATABASE_URL` to separate PostgreSQL URLs. Both roles initialize the control schema. The API also waits for history PostgreSQL and initializes its schema. The controller connects to history PostgreSQL on demand for deletion. It can start, stop and recover workers during a history outage. Deletion stays pending until cleanup succeeds.

## Session API

Use the [signed-in browser session](../docs/AUTH.md#login-flow) and send the configured `Origin` on mutations. A session's `state` describes the observed worker lifecycle. `desired_state` is the target (`running`, `stopped` or `deleted`). `run.status` describes the current or most recent run. See [session cost](../docs/METRICS.md#session-cost) for the estimate fields.

| Method and path | Action |
| --- | --- |
| `GET /api/me` | Get the signed-in account and permitted agent profiles. See [profile availability](../docs/AUTH.md#managing-agent-profiles) for the meaning of `null` and `[]`. |
| `GET /api/providers` | List configured provider IDs and display names. Registration does not check credential validity. |
| `POST /api/sessions` | Create an interactive session with `provider`, optional `profile` (defaults to `interactive-developer`), `model` and `title`. Supply an `Idempotency-Key` to retry session creation. |
| `GET /api/sessions` | List your visible sessions, titles, modes and statuses. |
| `GET /api/sessions/events` | Subscribe to server-sent events. Each connection receives a `snapshot` and permitted `profiles` followed by `session` updates, `removed` IDs and new `profiles` values on changes, outages and recovery. |
| `GET /api/sessions/{id}/messages` | Read saved messages for ready, stopped or failed sessions. Ready sessions include pending requests and a live event cursor. |
| `GET /api/sessions/{id}/runs` | List run metadata and outcomes, newest first. |
| `GET /api/sessions/{id}` | Get the session and its latest run. Wait for `ready` before sending interactive messages. |
| `PATCH /api/sessions/{id}` | Update the session's title. |
| `POST /api/sessions/{id}/start` | Restart an interactive session. |
| `POST /api/sessions/{id}/stop` | Stop the worker and retain the PVC. The old `DELETE /api/sessions/{id}` stop alias now returns 405. Use the explicit stop or delete endpoint. |
| `POST /api/sessions/{id}/delete` | Permanently delete the session, transcript and workspace PVC. |

For live chat, prefix the [worker API](../worker/README.md#worker-api) paths `/messages`, `/events`, `/requests`, `/requests/{request}` and `/interrupt` with `/api/sessions/{id}`. For example, send decisions to `POST /api/sessions/{id}/requests/{request}`.

Interactive messages accept JSON bodies up to **1 MiB** (1,048,576 bytes), including field names and JSON escaping. Oversized prompts return HTTP 413. An embedded NUL returns HTTP 400. The proxy allows 45 seconds for response headers, covering provider delivery and history writes. A valid submission receipt is HTTP 202 with a positive integer `turn_id`. Retry uncertain submissions with the same key. The [one-shot lifecycle](../docs/ARCHITECTURE.md#one-shot-dispatch) remains internal until a profile authorizes it.
