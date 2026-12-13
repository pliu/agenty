# Agenty architecture

Agenty runs Claude Code and Codex in Kubernetes. A Go coordinator manages session lifetimes and serves a browser UI. Each active session has a Python worker that owns one agent process and its conversation.

For installation, see the [quick start](../README.md#quick-start). For package dependencies, tests, and extension points, see the [module guide](MODULES.md).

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

Envoy routes the embedded UI and [session API](../orchestrator/README.md#session-api) to the coordinator. The coordinator proxies selected requests directly to worker pod IPs and forwards streaming responses immediately. Workers have no individual ingress routes. The coordinator also receives [turn reports](METRICS.md#delivery-and-limits) from workers.

The coordinator watches labeled pods in its own namespace. After the watch cache synchronizes, four queue consumers reconcile different sessions concurrently. Each session ID is processed serially. Writes to session metadata and pod events both enqueue work. A startup scan and periodic scans recover missed work. Transient errors use backoff.

## What survives a restart

| Owner | Contents | Lifetime |
| --- | --- | --- |
| Coordinator SQLite database | Session settings, title, revision, worker and volume identities, run metadata, estimated session cost, report cursors, retry keys and prompt digests | Coordinator PVC, across pod replacements |
| Coordinator pending run | One-shot prompt text awaiting a worker receipt | Cleared on acknowledgement or run termination |
| Session PVC | `history.sqlite3`, workspace, provider conversation ID and provider state | Created on first start, retained on stop, removed on session deletion |
| Worker memory | Active provider connection, pending input futures and bounded event replay | One worker process |
| Browser memory | Drafts, retry keys and displayed messages | Current page |

Only the worker reads and writes the transcript. The coordinator can serve session metadata independently of worker availability.

The chart runs one coordinator replica with a `Recreate` update strategy. The queue and event subscribers are process-local. The [scaling proposal](SCALING.md) describes how to share state, distribute session notifications and coordinate controller ownership.

These lifetimes assume the cluster still exists. See [removing a cluster](../../kind/README.md#remove-a-cluster) for the effect on local volumes.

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

The diagram shows typical paths. A session can have only one active run. The coordinator stores the requested `desired_state` separately from the observed `state` so it can resume reconciliation after a restart. A delete request can arrive in any state.

### Interactive recovery

When an interactive worker disappears or exits while the target is `running`, the coordinator records the interrupted run and enters `recovering`. It waits for the previous pod to disappear before starting a new run on the same volume. The adapter resumes saved provider state. The worker marks unfinished turns interrupted and cancels pending approvals. It never resubmits the prompt.

The first replacement is immediate. Repeated short-lived runs trigger exponential backoff from two seconds to one minute. A run lasting at least a minute resets the delay on its next interruption. The recovery state and delay survive a coordinator restart. An explicit Stop or Delete supersedes recovery. Resource identity mismatches and permanent provisioning errors still require intervention.

### One-shot dispatch

1. On [submission](../orchestrator/README.md#submitting-one-shot-work), the coordinator commits the run and pending prompt before acknowledging the client.
2. The controller verifies or creates the session volume and records its identity before provisioning a worker. Kubernetes mounts the claim and injects the selected provider's credentials.
3. Once the worker is ready, the controller conditionally claims dispatch and posts the prompt to `/messages`. It uses the **run ID** as the worker's idempotency key.
4. The worker records the turn before handing it to the agent. A retry with the same key and text returns the same turn ID. The coordinator clears the pending text when it records that receipt.
5. The worker records the result and reports its outcome through the container termination message. The controller records the outcome, removes the pod and returns the session to `stopped`.

The coordinator retains a digest for checking client retries. A lost one-shot worker ends the run as interrupted. Because external tool calls may already have taken effect, only a new submission can start another run.

## Consistency and streaming

- A session update and the associated run change commit together. A stale revision cannot overwrite a newer stop or delete request.
- Kubernetes resource names are reusable. The runtime checks session labels and recorded UIDs, applies UID preconditions to deletes, and rejects a missing or replaced session volume on restart.
- The coordinator sends `Agenty-Worker-UID` to guard against a recycled pod IP. A mismatched worker rejects the request. Client authentication is separate from this routing check.
- The browser subscribes separately to [session updates](../orchestrator/README.md#session-api) and the selected [worker's conversation stream](../worker/README.md#stream-a-conversation). This lets the sidebar stay live while workers come and go.

## Deployment boundaries

The coordinator's [Role](../orchestrator/helm/templates/role.yaml) allows pod and PVC operations in its namespace. Worker pods have service account token mounting disabled. The local runtime sets `WORKER_ALLOW_UNAUTHENTICATED=true` and relies on a trusted cluster network.

The provider registry selects the [credential setup](../README.md#credentials) when building a worker pod. The public provider catalog exposes only IDs and display names.
