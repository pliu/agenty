# Scaling Agenty

**Status — proposal.** Keep the single coordinator and SQLite for local development. For a larger deployment, first measure the workload, then share session state and scale the HTTP API independently. Start with one active controller. Add controller shards only if a single controller cannot meet measured startup and recovery targets.

The [current architecture](../ARCHITECTURE.md) assumes one active coordinator. Increasing the Helm replica count today would leave replicas with independent queues and browser subscriptions, competing for the same workers and a single SQLite volume.

## What one coordinator can handle

Track ready workers, worker starts per second, completed turns per second and connected browsers separately. A thousand idle workers produce very different load from a thousand simultaneous one-shot submissions. Stopped sessions consume storage and increase session-list size even when there is no worker pod.

### Measured baseline

At [`b53f2dd`](https://github.com/pliu/agenty/commit/b53f2dd9a53a47590e83145638856f4bfb64df1e), a local Go test took **35.2–36.5 ms** to list and reconcile **1,000 already-ready sessions** in each of five passes. The median was 36.1 ms. All five passes completed without reconciliation errors.

The test used a temporary file-backed SQLite database, the instrumented store, the real [work queue](orchestrator/internal/controller/queue.go) with four consumers, and the [Kubernetes runtime](orchestrator/internal/runtime/kubernetes/runtime.go) with a prefilled informer cache. Each cached pod already matched its recorded worker UID and had a ready condition and pod IP. Timing began after setup and ended when the queue processed all 1,000 sessions.

This measures the cost of checking unchanged state. It excludes cache synchronization, Kubernetes API calls, pod startup, agent execution, concurrent writes, browser traffic and worker reports. **The maximum number of active agents remains unmeasured.** Four consumers cap simultaneous reconciliation attempts. They do not hold a slot for each running agent.

### Worker capacity on kind

The local cluster had one eligible worker node when measured. New workers use the [chart's resource requests](orchestrator/helm/values.yaml). Divide each remaining resource by the corresponding request, round down and take the smallest result.

| Resource | Remaining after existing requests | Per worker | Additional pods |
| --- | ---: | ---: | ---: |
| CPU | 7,690 millicores | 100 millicores | 76 |
| Memory | ~7,084 MiB | 256 MiB | 27 |
| Pod slots | 102 | 1 | 102 |

The resulting **27 pods** is a scheduling estimate for that snapshot. Each worker can use up to 2 GiB of RAM and two CPUs. Docker shares its roughly 8 GiB across the kind nodes and other containers. Several system pods reserve no memory. Measure actual memory use, CPU throttling and disk pressure before choosing a concurrency limit.

Adding worker nodes requires the `agenty.local/worker=true` label, enough storage, and a credential source on every eligible node. The current Codex bootstrap reads a node-local file. Local session volumes can also pin a restarted worker to the original node. Test volume reattachment and credential availability before relying on cross-node recovery.

## First improvements on a single coordinator

| Symptom | Current behavior | Proposed change |
| --- | --- | --- |
| New pods appear slowly during bursts | The [client-go defaults](https://github.com/kubernetes/client-go/blob/v0.36.1/rest/config.go) allow 5 requests per second with a burst of 10. A cold start can require a pod lookup, claim lookup, claim creation and pod creation. | Measure client throttling separately from scheduling and image pull time. Make client QPS, burst and queue concurrency configurable. Cap outstanding starts and budget API traffic across replicas. |
| Database reads grow with open tabs | [Session events](orchestrator/internal/api/events.go) trigger one database read per subscriber per update. At 100 updates/s and 100 subscribers this can mean 10,000 reads/s. | Coalesce updates by session, fetch once per API process and distribute an immutable summary to local subscribers. Retain bounded queues and snapshot recovery for slow clients. |
| Writes or snapshots delay requests | SQLite uses one connection. Each browser reconnect loads all sessions. | Measure store latency and snapshot size. Page older stopped sessions, then adopt shared storage when write contention or availability requires it. |
| Live chat saturates the process | The coordinator proxies worker HTTP and server-sent events (SSE). | Track open streams, bytes per second, memory and file descriptors. Scale API replicas independently of lifecycle work. |

Tune one limit at a time. Increasing queue concurrency while the Kubernetes client is throttled can simply move the wait into the client. Increasing API replicas also multiplies database pools and informer caches.

## Proposed deployment

Keep one Go binary with three proposed roles. `all` retains the current local setup. `api` serves the UI, session API, SSE, worker proxy and turn reports. `controller` manages worker pods, claims, recovery and one-shot dispatch. These roles are proposed interfaces and are not available as flags today.

```mermaid
flowchart LR
    Browser --> Envoy --> Service[API Service]
    Service --> A[API replica A]
    Service --> B[API replica B]
    A <--> DB[(PostgreSQL)]
    B <--> DB
    C[Active controller] <--> DB
    C --> K[Kubernetes API]
    C --> L[Leadership Lease]
    Standby[Standby controller] --> L
    A <-->|HTTP and SSE| W[Worker pods]
    B <-->|HTTP and SSE| W
    W -->|Turn reports| Service
    C -->|One-shot dispatch| W
    W --> PVC[(Session volumes)]
```

### 1. Share metadata and notifications

Implement PostgreSQL behind [`session.Store`](orchestrator/internal/session/store.go). Keep session creation keys, unique run keys, conditional revision checks, pending prompts, worker and volume identities, retry state and cost estimates. Keep transcripts and workspaces on worker volumes. Run the existing store contract tests against both backends.

In one transaction, validate the current worker and run, advance the report cursor only for a newer turn, and apply its cost. Publish a change only after a successful write. Retries through another API replica must leave the charge unchanged.

Use PostgreSQL [`NOTIFY`](https://www.postgresql.org/docs/current/sql-notify.html) in the transaction to signal changed session IDs. Subscribe on a dedicated connection in each process. Commit [`LISTEN`](https://www.postgresql.org/docs/current/sql-listen.html) before loading the initial snapshot. On reconnect, resubscribe and refresh from the database. Notifications can be missed, so the controller also scans persisted active work at startup and periodically. Keep report-only changes out of the lifecycle queue.

### 2. Scale the API

Route Envoy and internal worker reports to an API-only Service. Start with two API replicas. Each replica can resolve a ready worker using a read-only pod cache, check its recorded UID and proxy requests. Give pod and claim mutation permissions only to controllers. Keep metrics and report endpoints off the public HTTPRoute.

An open SSE stream stays with its serving replica. After a disconnect, any replica can serve a fresh session list and reconnect to the same worker. Reuse the worker event cursor where available and reload the transcript snapshot when replay has expired. Drain streams during rollouts and test reconnects without sticky sessions.

Scrape replicas separately. Sum rates of per-process counters and aggregate histogram buckets before calculating percentiles. A database-wide gauge such as `agenty_sessions` repeats the same population on every replica. Export it from one owner or use `max by (provider, mode, state)` to avoid double counting.

### 3. Add controller failover

Run multiple controller pods with one active leader selected through a [Kubernetes Lease](https://kubernetes.io/docs/concepts/architecture/leases/). Grant the controller ServiceAccount access to the election Lease. After acquiring leadership, synchronize the pod cache, scan active sessions and start the queue. On leadership loss, stop accepting work and cancel in-flight operations.

Election improves availability. It does not guarantee that an old controller has stopped. Guard state changes with an ownership generation checked by the store. Retain revision checks, deterministic pod names, UID preconditions for deletion and run IDs for idempotent dispatch. A stale controller must never remove a replacement worker or replay an interrupted one-shot prompt.

### 4. Partition lifecycle work only if needed

If queue wait grows under sustained demand while the database and Kubernetes API have headroom, assign sessions to a fixed set of logical shards. For example, use the first byte of SHA-256 of the session ID for 256 shards. Changing the replica count then moves shard ownership without changing a session's shard.

Store an owner, expiry and monotonically increasing generation per shard. Renew ownership, reject stale generations on writes, and enqueue a shard's active sessions when taking it over. Filter events and periodic scans to owned shards. Moving a shard should leave healthy worker pods and their volumes in place. Track skew and rebalance hot shards before adding more replicas.

## How to choose the next step

Use the [metric reference](METRICS.md) to establish a baseline. Add queue wait time, client throttling, stream throughput and database pool wait measurements to the load harness. Run each workload at increasing concurrency against simulated providers before using paid or subscription capacity.

| Workload | What to measure or verify |
| --- | --- |
| Ready workers at rest | Scan duration, CPU, memory, informer size and database reads as population grows |
| Cold starts and restarts | Starts per second, p95 time to readiness, queue wait, API throttling, PVC binding and image pulls |
| Interactive streams | Concurrent tabs, events per second, reads per update, reconnect latency and slow subscriber recovery |
| Short one-shot jobs | Dispatch latency, report throughput, duplicate receipts and cumulative cost after the pod exits |
| Failure and recovery | Kill an API replica, interrupt the database listener, transfer controller leadership during dispatch and test a worker loss. Verify no duplicated turn or charge, no lost stop request and no deletion of a replacement pod. |

Record the workload mix, resource budgets, target latency and error budget for each run. Choose the smallest deployment that meets those goals with spare capacity during failover. If worker memory or provider quotas saturate first, address those constraints before adding coordinator replicas.
