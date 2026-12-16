# Module guide

Start with the [architecture](ARCHITECTURE.md) for request flow, persistence and recovery. This guide maps changes to the code that owns them.

## Coordinator

[main.go](../orchestrator/main.go) configures the control and history pools for each role and manages HTTP shutdown and the database listener. [api.go](../orchestrator/api.go) wires authentication, profiles and session updates. [controller.go](../orchestrator/controller.go) wires leases, the Kubernetes runtime and controller readiness. [pool.go](../orchestrator/pool.go) creates and drains the watch, queue and subscriptions for each controller assignment. The coordinator is one Go module.

| Package | Responsibility |
| --- | --- |
| [session](../orchestrator/internal/session) | Domain types, read-only session and run summaries, storage contracts, [one-shot submission](../orchestrator/internal/session/oneshot.go), [dispatch admission](../orchestrator/internal/session/admission.go), [report acceptance](../orchestrator/internal/session/report.go), [routing](../orchestrator/internal/session/routing.go), run creation, policy defaults, idempotency and conditional state transitions. Depends only on the standard library. |
| [history](../orchestrator/internal/history) | Turn writes, receipts and transcript storage contract. The [PostgreSQL implementation](../orchestrator/internal/storage/postgres/history.go) uses a separate database. |
| [storage/postgres](../orchestrator/internal/storage/postgres) | Schema initialization, [read projections](../orchestrator/internal/storage/postgres/projections.go), [revision checks](../orchestrator/internal/storage/postgres/lifecycle.go), row locks, fencing and notifications. Maps the existing `pod_uid` and `claim_uid` columns to runtime-independent IDs. |
| [runtime](../orchestrator/internal/runtime) | `WorkerRuntime` for lifecycle operations on worker references, pod specifications and volume references. |
| [runtime/kubernetes](../orchestrator/internal/runtime/kubernetes) | Kubernetes configuration, informer, [pod identity](../orchestrator/internal/runtime/kubernetes/identity.go), [volume ownership](../orchestrator/internal/runtime/kubernetes/volume.go), provider credential wiring and [pod status interpretation](../orchestrator/internal/runtime/kubernetes/status.go). |
| [coordination](../orchestrator/internal/coordination) | Kubernetes membership and shard Leases, rendezvous hashing, renewal and cancellation. |
| [controller](../orchestrator/internal/controller) | [Observation](../orchestrator/internal/controller/observation.go) classifies the worker identity. [Decisions](../orchestrator/internal/controller/decision.go) determine an action and recheck delay. The [reconciler](../orchestrator/internal/controller/reconciler.go) executes the action through runtime, lifecycle and sender interfaces. `queue.go` uses the client-go workqueue library for scheduling. |
| [worker](../orchestrator/internal/worker) | Go HTTP client for one-shot delivery and reverse proxy for live chat, approvals and events. Receives a resolved address and worker ID. |
| [metrics](../orchestrator/internal/metrics) | Role-specific Prometheus collectors share storage metrics. The API records HTTP, SSE, population and turn reports. The controller records queue and lifecycle metrics. |
| [turns](../orchestrator/internal/turns) | Validates incoming turn reports and calculates a cost update through pricing. Only accepted reports reach metrics. Shares a [contract fixture](../contracts/worker.json) with Python. |
| [provider](../orchestrator/internal/provider) | Public provider identities and enabled catalog, independent of pod configuration. |
| [pricing](../orchestrator/internal/pricing) | Converts provider estimates and token counts into session cost updates. |
| [auth](../orchestrator/internal/auth) | OIDC login, browser sessions, request authentication and stream revocation. |
| [api/v1alpha1](../orchestrator/api/v1alpha1) | Kubernetes resource types and validation markers. Run `make generate_crds` after editing the types. |
| [profile/kubernetes](../orchestrator/internal/profile/kubernetes) | Typed Kubernetes client, profile list, watch, recovery and conversion from AgentProfile resources to launch policies. |
| [profile](../orchestrator/internal/profile) | Read-only profile snapshots, launch eligibility, session visibility and public descriptions for [agent profiles](AUTH.md#managing-agent-profiles). |
| [api](../orchestrator/internal/api) | [Routes](../orchestrator/internal/api/router.go), login principal conversion, [proxy request rules](../orchestrator/internal/api/proxy.go), session responses, run submission and SSE. |
| [ui](../orchestrator/internal/ui) | Static assets embedded at compile time. Rebuild the coordinator after editing them. |

Session state belongs in `session`. Keep worker pod and PVC types in `runtime/kubernetes` and SQL in `storage/postgres`. A runtime reports what it observes. The controller selects the action. The [session recovery policy](../orchestrator/internal/session/recovery.go) owns the startup failure budget and backoff based on observation time.

## Worker

The [worker package](../worker/src/agenty_worker) and [tests](../worker/tests) have separate source trees. [pyproject.toml](../worker/pyproject.toml) defines the package and its dependencies.

| Module | Responsibility |
| --- | --- |
| [`supervisor.py`](../worker/src/agenty_worker/supervisor.py) | Provider lifetime, availability and terminal outcomes independent of persistence. |
| [`__main__.py`](../worker/src/agenty_worker/__main__.py) | Read environment settings, prepare the workspace, select the provider and report the final outcome. |
| [server.py](../worker/src/agenty_worker/server.py) | aiohttp routes, request validation, optional bearer authentication, streaming responses and server shutdown. |
| [turn.py](../worker/src/agenty_worker/turn.py) | The local turn ID, provider ID, metrics, completion task and terminal status shared by delivery and provider callbacks. |
| [worker.py](../worker/src/agenty_worker/worker.py) | Turn admission, duplicate delivery, provider host callbacks and the interface used by the HTTP server. |
| [inputs.py](../worker/src/agenty_worker/inputs.py) | Pending approval and question futures, answer validation, cancellation and resolution events. |
| [metrics.py](../worker/src/agenty_worker/metrics.py) | Turn and tool outcomes, late usage, report ordering and bounded delivery. [agents/usage.py](../worker/src/agenty_worker/agents/usage.py) normalizes provider token usage and errors. |
| [events.py](../worker/src/agenty_worker/events.py) | Record events, encode SSE frames, manage bounded replay and disconnect slow subscribers. |
| [seed_codex.py](../worker/src/agenty_worker/seed_codex.py) | Initialize a private Codex home with access credentials in the worker init container. |
| [history.py](../worker/src/agenty_worker/history.py) | Coordinator history client, transport retries and receipt validation. |
| [agents](../worker/src/agenty_worker/agents) | Provider registry, host protocol, Claude SDK and Codex app-server adapters. [rpc.py](../worker/src/agenty_worker/agents/rpc.py) handles subprocess JSON-RPC transport. |

## Browser

The UI uses native ES modules and requires no build step. [app.js](../orchestrator/internal/ui/app.js) connects user actions to the other modules.

- [api.js](../orchestrator/internal/ui/api.js) owns HTTP requests, URL construction and validation of submission receipts.
- [streams.js](../orchestrator/internal/ui/streams.js) loads conversation snapshots on selection and handles session updates, live events and reconnection.
- [state.js](../orchestrator/internal/ui/state.js) tracks sessions, selection, launch options and drafts.
- [submissions.js](../orchestrator/internal/ui/submissions.js) owns retry keys and distinguishes terminal receipts from ambiguous failures.
- [render.js](../orchestrator/internal/ui/render.js) updates the DOM, renders Markdown and approval forms, and manages control availability and error messages by source.

## Extension points

### Add an agent

1. Implement [`Agent`](../worker/src/agenty_worker/agents/base.py) in a new [adapter module](../worker/src/agenty_worker/agents). Initialize provider files in `prepare_state(state_dir)`, keep the session open in `run()`, accept turns in `send()` and cancel active work in `interrupt()`.
2. Use `AgentHost` to restore and save the provider session ID, signal readiness and completion, emit events and await approvals or answers. Normalize usage and errors for [turn reporting](METRICS.md#turns).
3. Register the class in [`PROVIDERS`](../worker/src/agenty_worker/agents/__init__.py). Install required SDKs or CLIs in the [worker image](../worker/Dockerfile).
4. Register the ID and display name in the [catalog](../orchestrator/internal/provider/catalog.go) and a pod configuration function in [providers.go](../orchestrator/internal/runtime/kubernetes/providers.go). Supply credentials at runtime and verify that only the intended workers receive them. Add any provider-specific pod diagnosis alongside the configuration hook. Define cost estimation in [pricing](../orchestrator/internal/pricing/cost.go).
5. Rebuild both images. `GET /api/providers` drives the UI picker and the API validates against the same registry. Check that the worker image supports every advertised ID.

### Add a storage backend

Implement [session.APIStore](../orchestrator/internal/session/store.go) under `internal/storage` and select it in `main.go`. Implement [auth.Store](../orchestrator/internal/auth/browser.go) for login state with single-use flows and revocation shared across replicas. Preserve the launch policy and owner bindings, creation-key uniqueness per binding, per-session run-key uniqueness, atomic session and run updates, revision checks, desired state, restart counts and deletion of associated runs. Implement grouped session counts and a report cursor per run. Advance the cursor and update the cost in the same transaction. Lifecycle writes must preserve the balance. Return `session.ErrNotFound` for a missing session. Run the `WithAdmission` callback under the session lock and shard fence, then commit the receipt and revision together. Fetch the current run under the session lock before calling `ReportState.Accept`. Return the grant and endpoint together from `Route`. Return `session.Summary` from `Summary` and `ListOwned`. Scope the list query to the issuer and subject. This projection excludes private routing and prompt data and cannot be passed to a conditional write. Use `ListenUpdates` for API subscriptions. Implement `ControllerStore` for per-shard subscriptions, scans and fencing. Return a `ScopedStore` only after acquiring a shard fence. Only `GetForReconcile` may return a cleanup record for a deleted session. Pass operation timings to the metrics callback without importing Prometheus into storage. Keep public reads in `Catalog` and turn identity lookups and accounting in `ReportStore`. Use the [PostgreSQL tests](../orchestrator/internal/storage/postgres/store_test.go) as examples.

### Add a worker runtime

Implement [WorkerRuntime](../orchestrator/internal/runtime/runtime.go). Keep persistent storage separate from the live worker. Use WorkerRef for lookup, WorkerSpec for creation and VolumeRef for claim operations. Verify identities before returning an endpoint or deleting resources. Map permanent provisioning errors to `runtime.Rejected` and return other failures for retry. Wire readiness and change notifications in `controller.go`. The [in-memory controller tests](../orchestrator/internal/controller/reconciler_test.go) show how to exercise the lifecycle without a cluster.

## Local verification

Run these commands from the repository root with Go 1.26, Node.js 24, Helm and Python 3.11 or newer. Tests use simulated providers and fake Kubernetes clients. Set `AGENTY_TEST_DATABASE_URL` to a disposable PostgreSQL URL with schema creation privileges. Each integration test creates and drops its own schema. Without the variable, database-backed tests are skipped. For example, start a local test database with Docker.

```sh
docker run --rm -d --name agenty-test-db -p 127.0.0.1:55432:5432 -e POSTGRES_PASSWORD=fixture postgres:17-bookworm
export AGENTY_TEST_DATABASE_URL='postgres://postgres:fixture@127.0.0.1:55432/postgres?sslmode=disable'
until docker exec agenty-test-db pg_isready -h 127.0.0.1 -U postgres; do sleep 1; done
```

Run these checks, then use `docker stop agenty-test-db` to remove the test instance.

```sh
(cd agenty/orchestrator && go test -count=1 -race ./... && go vet ./...)
node --test agenty/orchestrator/internal/ui/ui.test.mjs
docker build agenty/worker
sh agenty/check-helm.sh
```

Create a Python environment once, then run the worker suite.

```sh
cd agenty/worker
python3 -m venv .venv
.venv/bin/python -m pip install -e .
.venv/bin/python -m unittest discover -s tests
```

For a live check, follow the [quick start](../README.md#quick-start). Verify that the configured providers appear, an interactive session resumes after stop and start, and a second user cannot see the first user's session. Live prompts use the configured provider account.
