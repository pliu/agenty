# Agenty architecture

Agenty runs Claude Code and Codex in Kubernetes. A Go coordinator manages session lifetimes and serves a browser UI. Each active session has a Python worker that owns one agent process and its conversation.

For installation, see the [quick start](../README.md#quick-start). For package dependencies, tests, and extension points, see the [module guide](MODULES.md).

## Request path

```mermaid
flowchart LR
    Browser -->|HTTP and SSE| Envoy
    Envoy --> API[API replicas]
    Envoy -->|local login| Dex
    API -->|OIDC| Dex
    API <-->|sessions and notifications| DB[(PostgreSQL)]
    Controller[Controller replicas] <-->|assigned sessions| DB
    Controller <-->|leases, pod watches and PVCs| K8s[Kubernetes API]
    API -->|list and watch AgentProfiles| K8s
    API <-->|HTTP and SSE over pod IP| Worker
    Worker -->|turn measurements| API
    Controller -->|one-shot dispatch| Worker
    Prometheus --> API
    Prometheus --> Controller
    Worker -->|turns and approvals| Agent[Claude Code or Codex]
    Worker -->|history and workspace| State[(Session PVC)]
```

Envoy routes the embedded UI and [session API](../orchestrator/README.md#session-api) to the API Service. The API checks [sign-in and session ownership](AUTH.md) before forwarding a request. Any replica can proxy a chat using the worker address and UID recorded in PostgreSQL. Only ready workers with a known identity are eligible. Workers send [turn reports](METRICS.md#delivery-and-limits) to the same internal Service. They have no individual ingress routes.

The API watches AgentProfiles and converts them to immutable launch policies. Controllers manage worker pods and volumes. Each watches the worker pods for its assigned shards. Shard queues share four reconciliation slots per controller. A keyed queue serializes work on each session and backs off after transient errors. See [shard assignment and failover](SCALING.md#shard-assignment-and-failover) for membership, fencing and recovery.

## Data flow inside the coordinator

The API reads a summary for lists and session events. A proxy request reads the launch grant and worker or reader endpoint in one query. The session package checks whether the requested operation is allowed for that endpoint. A stopped session can serve a history snapshot only during its reader lease.

A controller reads the session’s reconciliation state, classifies the observed pod and chooses an action using the observation time. The decision includes the next check delay. The executor verifies shard ownership before external writes and passes exit evidence to the lifecycle update. The runtime receives only the identity and configuration needed for that operation.

PostgreSQL locks and loads the current rows before the session package checks dispatch eligibility or accepts a turn report. The transaction commits any receipt repair, report cursor and balance changes together. Notifications become visible after commit.

## What survives a restart

| Owner | Contents | Lifetime |
| --- | --- | --- |
| PostgreSQL database | Browser sessions, login flows, launch policy, profile ID, owner, session settings, title, revision, worker address, worker and volume identities, run metadata, estimated session cost, report cursors, retry keys and prompt digests | PostgreSQL PVC, across pod replacements |
| Coordinator pending run | One-shot prompt text awaiting a worker receipt | Cleared on acknowledgement or run termination |
| Session PVC | `history.sqlite3`, workspace, provider conversation ID and provider state | Created on first start, retained on stop, removed on session deletion |
| Worker memory | Active provider connection, pending input futures and bounded event replay | One worker process |
| Browser memory | Drafts and displayed messages | Current page |
| Browser session storage | Opaque key and request digest for an unacknowledged submission | Current tab, including page reloads when storage is available |

Only the worker reads and writes the transcript. The coordinator can serve session metadata independently of worker availability.

Queues and event subscribers are process-local. Reconnecting clients can reach a different API replica. Session list streams start with a fresh snapshot.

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
    failed --> starting: Retry after correcting setup
    failed --> stopping: Stop
    stopping --> stopped: Worker gone
    stopped --> deleting: Delete
    deleting --> [*]: Worker and volume gone
```

The diagram shows typical paths. A session can have only one active run. The coordinator stores the requested `desired_state` separately from the observed `state` so it can resume reconciliation after a restart. A delete request can arrive in any state.

### Interactive recovery

When an interactive worker disappears or exits while the target is `running`, the coordinator records the interrupted run and enters `recovering`. It waits for the previous pod to disappear before starting a new run on the same volume. The adapter resumes saved provider state. The worker marks unfinished turns interrupted and cancels pending approvals. It never resubmits the prompt.

Before changing endpoint eligibility or automatically tearing down a pod based on a cached observation, the controller verifies the live pod and re-evaluates the decision. A provider crash ends the worker process. An interactive worker that remains unready for 30 seconds also enters recovery. If a Codex start request times out before the adapter can establish whether it was accepted, the worker retires the connection before another prompt can be submitted. Late messages for a different provider turn are ignored. Startup timeouts and permanent setup errors retire the verified pod and retain the session volume.

The first replacement is immediate. Repeated short-lived runs trigger exponential backoff from two seconds to one minute. A minute of readiness resets the delay on the next interruption. Reaching readiness immediately clears the separate startup failure count. Transient provider disconnects and timeouts before readiness count toward the same budget as unexpected pod exits. After five consecutive pre-readiness exits the controller stops automatic replacement and offers manual Start. The recovery state and delay survive a coordinator restart. An explicit Stop or Delete supersedes recovery. Resource identity mismatches and permanent provisioning errors still require intervention.

The browser reuses an idempotency key when retrying session creation or a prompt after an ambiguous response. The worker saves the interactive key and prompt in the same transaction on the session volume. A retry receives the previous turn ID even if the worker has restarted. If the worker died after saving a prompt, the turn may be interrupted. A terminal failure receipt keeps the draft and explains that the next Send starts a new turn. The browser clears a key after a receipt, a definite rejection on the first attempt or a confirmed deletion. A lost response leaves the key intact even if the session disappears from a list or a later retry is rejected. The browser keeps each unresolved request separately by digest across reloads. Sending identical text again offers a choice between recovering the receipt and intentionally starting new work.

### One-shot dispatch

1. On submission, the coordinator commits the run and pending prompt before acknowledging the client.
2. The controller verifies or creates the session volume and records its identity before provisioning a worker. Kubernetes mounts the claim and injects the selected provider's credentials.
3. Once the worker is ready, the controller conditionally claims dispatch and posts the prompt to `/messages`. It uses the **run ID** as the worker's idempotency key.
4. The worker records the turn before handing it to the agent. A retry with the same key and text returns the same turn ID. The coordinator commits the receipt and clears pending text under the admission lock. A validated turn report or a run-specific receipt in the termination message can repair a lost response. The session-wide watermark alone cannot establish admission.
5. The worker records the result and reports its outcome through the container termination message. The controller records the outcome, removes the pod and returns the session to `stopped`.

Every delivery attempt checks the current revision, run, worker UID, address and controller fence under a session row lock. Stop or Delete committed first prevents delivery. An in-flight admission holds the lock for up to three seconds. After admission, Stop terminates the worker and cannot undo external effects. A pending prompt that reaches the worker idle timeout ends the run as failed.

The coordinator retains a digest for checking client retries. A lost one-shot worker ends the run as interrupted. Because external tool calls may already have taken effect, only a new submission can start another run.

## Reading a stopped session

Stopped sessions with a recorded claim UID advertise `history_available`. A history request records a temporary reader identity. The controller verifies the claim and starts a pod with the same deterministic name as the agent, a read-only mount and no provider credentials. The reader opens a private copy of SQLite and its write-ahead log. This recovers interrupted output without modifying the original. If the worker stopped before creating SQLite, the reader returns an empty transcript. Unreadable or corrupt databases still surface as errors. The API proxies only snapshot reads to this pod and verifies the pod UID. Starting a new run or deleting the session retires the reader first. The reader expires after 90 seconds and has an independent Kubernetes deadline. PostgreSQL keeps the last run and its receipt unchanged.

## Consistency and streaming

- A session update and the associated run change commit together. A stale revision cannot overwrite a newer stop or delete request.
- Kubernetes resource names are reusable. The runtime requires the run label to match `WORKER_RUN_ID`, checks the session label and recorded UIDs, applies UID preconditions to deletes, and rejects a missing or replaced session volume on restart.
- The coordinator sends `Agenty-Worker-UID` to guard against a recycled pod IP. A mismatched worker rejects the request. On a one-shot routing conflict the controller reads the pod directly from Kubernetes. A corrected address is eligible only for the same verified run and UID. For a finished run, the recorded UID must match. If creation returned too late to save a UID, the controller checks the preallocated creation marker on the resource and the run label. Deletion retains cleanup identities, including the finished runs and their pod UIDs, for ten minutes so a later owner can remove late pods and claims. Unknown identities require operator intervention. Client authentication is separate from this routing check.
- The browser subscribes separately to [session updates](../orchestrator/README.md#session-api) and the selected [worker's conversation stream](../worker/README.md#stream-a-conversation). This lets the sidebar stay live while workers come and go.

## Deployment boundaries

Only controller pods use the [Role](../orchestrator/helm/templates/role.yaml) for pods, claims and Leases in their namespace. They can also read the release Service for worker ownership and list events to diagnose credential mount failures. API pods use a separate [namespaced Role](https://kubernetes.io/docs/reference/access-authn-authz/rbac/#role-and-clusterrole) to list and watch AgentProfiles. Worker pods have service account token mounting disabled. The local runtime sets `WORKER_ALLOW_UNAUTHENTICATED=true` and relies on a trusted cluster network.

The provider registry selects the [credential setup](../README.md#credentials) when building a worker pod. The authenticated provider catalog exposes only IDs and display names.
