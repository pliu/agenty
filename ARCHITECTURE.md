# Agenty architecture

Agenty runs Claude Code and Codex in Kubernetes. A Go coordinator manages session lifetimes and serves a browser UI. Each active session has a Python worker that owns one agent process and its conversation.

For installation, see the [quick start](README.md). For package dependencies, tests, and extension points, see the [module guide](agenty/MODULES.md).

## Request path

```mermaid
flowchart LR
    Browser -->|HTTP and SSE| Envoy
    Envoy -->|"/agenty/ and /api/"| Coordinator
    Coordinator -->|metadata and pending work| DB[(Coordinator PVC)]
    Coordinator -->|watch pods and manage pods and PVCs| K8s[Kubernetes API]
    Coordinator -->|HTTP and SSE over pod IP| Worker
    Worker -->|turn measurements| Coordinator
    Prometheus -->|internal metrics scrape| Coordinator
    Worker -->|turns and approvals| Agent[Claude Code or Codex]
    Worker -->|history and workspace| State[(Session PVC)]
```

Envoy routes `/agenty`, `/api/providers` and `/api/sessions` to one coordinator. The UI is embedded in the Go binary. The coordinator proxies selected worker routes and forwards streaming responses immediately. Workers have no individual ingress routes.

The coordinator watches labeled pods in its own namespace. After the watch cache synchronizes, four queue consumers reconcile different sessions concurrently. Each session ID is processed serially. Writes to session metadata and pod events both enqueue work. A startup scan and periodic scans recover missed work. Transient errors use backoff.

## What survives a restart

| Owner | Contents | Lifetime |
| --- | --- | --- |
| Coordinator SQLite database | Session settings, title, revision, worker and volume identities, run metadata, estimated session cost, report cursors, retry keys and prompt digests | Coordinator PVC, across pod replacements |
| Coordinator pending run | One-shot prompt text awaiting a worker receipt | Cleared on acknowledgement or run termination |
| Session PVC | `history.sqlite3`, workspace, provider conversation ID and provider state | Created on first start, retained on stop, removed on session deletion |
| Worker memory | Active provider connection, pending input futures and bounded event replay | One worker process |
| Browser memory | Drafts, retry keys and displayed messages | Current page |

A stopped session still has a title and run history. A fresh page can fetch its full transcript once a worker is ready again. A one-shot result can remain visible on the page that received it. The coordinator does not read transcript databases or archive responses.

The chart runs one coordinator replica with a `Recreate` update strategy. The queue and event subscribers are process-local. The [scaling proposal](agenty/SCALING.md) describes how to share state, distribute session notifications and coordinate controller ownership.

The default kind volumes belong to the cluster. Recreating the cluster can discard session data. The local image registry has its own Docker volume.

## Session lifecycle

A **session** is a resumable workspace. A **run** spans one worker lifetime. A **turn** is one prompt and its outcome.

```mermaid
stateDiagram-v2
    [*] --> starting: Create interactive
    [*] --> stopped: Create one-shot
    stopped --> starting: Start or submit
    starting --> ready: Worker ready
    starting --> failed: Provisioning failure
    ready --> recovering: Interactive worker lost
    starting --> recovering: Interactive pod removed
    recovering --> starting: Old pod gone and retry due
    recovering --> stopping: Stop
    ready --> stopping: Stop or one-shot exit
    starting --> stopping: Stop
    failed --> stopping: Stop
    stopping --> stopped: Worker gone
    stopped --> deleting: Delete
    deleting --> [*]: Worker and volume gone
```

The diagram shows typical paths. Delete can be requested from any live session state. A lost one-shot worker ends the run as interrupted. The coordinator never automatically starts another worker to repeat a potentially side-effecting prompt.

**Interactive sessions** start immediately. The browser sends turns to the ready worker through the coordinator. The coordinator persists the requested lifetime in `desired_state` separately from the observed `state`. Stop changes the target to `stopped` and releases the worker. Delete changes it to `deleted` and removes the session volume as well.

When an interactive worker disappears or exits while the target is `running`, the coordinator records the interrupted run and enters `recovering`. It waits for the previous pod to disappear before starting a new run on the same volume. The adapter resumes saved provider state. The worker marks unfinished turns interrupted and cancels pending approvals. It never resubmits the prompt.

The first replacement is immediate. Repeated short-lived runs trigger exponential backoff from two seconds to one minute. A run lasting at least a minute resets the delay on its next interruption. The recovery state and delay survive a coordinator restart. An explicit Stop or Delete supersedes recovery. Resource identity mismatches and permanent provisioning errors still require intervention.

**One-shot sessions** stay idle between prompts. A submission follows this sequence.

1. The browser posts the prompt and a unique `Idempotency-Key` to `/api/sessions/{id}/runs`. The coordinator commits the run and pending prompt before returning HTTP 202.
2. The controller verifies or creates the session volume and records its identity before provisioning a worker. Kubernetes mounts the claim and injects the selected provider's credentials.
3. Once the worker is ready, the controller conditionally claims dispatch and posts the prompt to `/messages`. It uses the **run ID** as the worker's idempotency key.
4. The worker records the turn before handing it to the agent. A retry with the same key and text returns the same turn ID. The coordinator clears the pending text when it records that receipt.
5. The worker records the result and reports its outcome through the container termination message. The controller records the outcome, removes the pod and returns the session to `stopped`.

Retried submissions with the same client key and text resolve to the original run. This supports lost acknowledgements. External tool side effects have no exactly-once guarantee.

## Consistency and streaming

- A session update and the associated run change commit together. A stale revision cannot overwrite a newer stop or delete request.
- Kubernetes resource names are reusable. The runtime checks session labels and recorded UIDs, applies UID preconditions to deletes, and rejects a missing or replaced session volume on restart.
- The coordinator sends `Agenty-Worker-UID` to guard against a recycled pod IP. A mismatched worker rejects the request. Client authentication is separate from this routing check.
- The session list uses server-sent events (SSE) with a fresh snapshot on reconnect. A selected worker has a separate stream. The UI reads `/messages`, then streams from `through_event_id`. An expired cursor or `snapshot.required` triggers a fresh snapshot.

## Metrics

Each worker sends a summary when a turn ends, including any token usage reported by the provider. The coordinator checks the current worker identity and atomically updates the estimated session cost and a per-run turn cursor to reject duplicate reports. The browser reads the stored estimate from the coordinator even after the worker exits. Prometheus scrapes the coordinator independently of worker lifetimes. See the [metric reference](agenty/METRICS.md) for timing and delivery semantics.

## Deployment boundaries

The supplied chart assumes a trusted local cluster. Anyone who can reach the coordinator can control sessions. The chart allows unauthenticated worker HTTP and disables service account token mounting in worker pods. The coordinator's [Role](agenty/orchestrator/helm/templates/role.yaml) allows pod and PVC operations in its namespace.

The provider registry selects credential wiring. Claude uses a Secret reference. A Codex init container reads the node's `auth.json` and seeds a private memory-backed home without a usable refresh token. The agent container receives the private copy. The API exposes only provider IDs and display names.

Tool approval policy is independent of worker lifetime. See [worker configuration](agenty/worker/README.md) for the behavior of `ask` and `unattended`.
