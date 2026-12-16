# Scaling Agenty

The [chart](../orchestrator/README.md#helm-configuration) runs two API pods and two controller pods by default. Scale the API for HTTP traffic and concurrent streams. Scale controllers for worker startup, recovery and lifecycle work. The control and history databases each have one PostgreSQL instance. The controller can reconcile workers during a history outage, but deletion waits for history cleanup. Increasing replicas also increases connection demand.

Each API replica maintains one [profile watch](AUTH.md#managing-agent-profiles) for its namespace. New launches use the local profile snapshot. Existing sessions use the owner and policy recorded in PostgreSQL. The number of watches scales with API replicas, independently of the number of sessions.

## Shard assignment and failover

Each session has one stable shard, the first byte of SHA-256 of its ID modulo 16. The database records the shard and both worker pods and PVCs carry `agenty.local/shard`. Changing the replica count leaves session assignments and running workers intact. Changing the shard count requires migrating labels and rows.

1. Every five seconds each controller lists the release's [Kubernetes Leases](https://kubernetes.io/docs/concepts/architecture/leases/) and renews its pod's membership Lease. Membership uses a fresh process identity on restart. The pod owns the membership Lease for garbage collection.
2. Rendezvous hashing ranks live members for each shard. Only the preferred member tries to claim or renew the shard Lease. Kubernetes resource versions protect concurrent updates. A contender waits until it has observed an unchanged Lease for 15 seconds before taking it over. Failover also includes polling, cache synchronization and database recovery time.
3. Each owned shard has an independent queue, PostgreSQL notification channel and pod watch. One connection per controller multiplexes the owned channels. On a membership change the controller drains only lost shards and starts newly acquired ones. Each list and watch uses a label selector such as `agenty.local/session,agenty.local/shard=4`. The API server filters those events before delivery.
4. After cache sync the controller installs a new write token in each assigned PostgreSQL `shard_fences` row. It rechecks the Kubernetes Lease holders while holding those row locks and commits only if it still owns the shards. Controller lifecycle writes lock the matching token for the transaction. A former owner cannot commit after takeover even with a fresh session revision. API requests continue to use revision and idempotency checks.
5. A failed renewal stops reconciliation. A local watchdog cancels the assignment after ten seconds without a successful renewal. Controllers also check their token before issuing external mutations. An in-flight Kubernetes or worker request cannot be rolled back by PostgreSQL. UID preconditions, stable pod names and durable run receipts protect retries.

Readiness for an assigned controller requires informer sync, a successful fence and the first active-session scan after subscription. If a shard fails or takes over 30 seconds to initialize, the controller drains that assignment and advertises the affected shard in the membership Lease's `agenty.local/paused-shards` annotation for 30 seconds. Healthy shards continue running. Peers can take over after the old Lease expires. If no eligible peer exists, the elected owner retries on its next heartbeat. Each restart verifies the Lease, installs a new fence and repeats the initial scan. A controller with no preferred shards can be ready. A controller still waiting to acquire any preferred lease stays unready until it owns and synchronizes all preferred shards. `LEASE_GROUP` identifies membership independently of the `COORDINATOR_SERVICE` address used for worker reports. Keep the group stable across upgrades.

The 16 Leases cap the number of active controllers. Rendezvous hashing can leave controllers idle even below that limit. Inspect the actual holders after a rollout.

```sh
kubectl -n agenty get leases -l agenty.local/lease=shard
kubectl -n agenty get pods -l agenty.local/session -L agenty.local/shard
```

## Session notifications

The store calls [`pg_notify`](https://www.postgresql.org/docs/current/sql-notify.html) inside the modifying transaction. API replicas subscribe to `agenty_sessions`. Controllers subscribe only to `agenty_work_<shard>` channels for owned shards. Reports update the UI without triggering reconciliation. Only session IDs travel over these channels. Outside the public schema, channel names include the schema OID to isolate installations sharing a database. A separate reader drains notifications during connection checks, coalesces repeated IDs and requests a fresh snapshot or scan on overflow.

After [`LISTEN`](https://www.postgresql.org/docs/current/sql-listen.html) is active and after each reconnect, the controller scans active IDs for its shards. The first scan and subsequent scans every minute verify pods directly with Kubernetes. This bounds the effect of a stalled watch, at the cost of one live lookup per active session per scan. Stable ready workers can use the informer cache without network calls. Startup checks and readiness changes use live pod reads. Only the live path queries Kubernetes Events for pending Codex mount failures. Reconciliation schedules startup, readiness and recovery deadlines. Pod watches drive deletion progress, with short retries for asynchronous volume deletion. Each API replica reads a changed session summary once and shares it across local subscribers. If that read fails or the database listener reconnects, the replica closes affected session list streams so browsers fetch a fresh snapshot. An open chat stream stays on one API replica until the client reconnects.

## What one coordinator can handle

Track ready workers, worker starts per second, completed turns per second and connected browsers separately. A thousand idle workers produce very different load from a thousand simultaneous one-shot submissions. Stopped sessions consume storage and increase session-list size even when there is no worker pod.

### Historical SQLite baseline

At [`b53f2dd`](https://github.com/pliu/agenty/commit/b53f2dd9a53a47590e83145638856f4bfb64df1e), a local Go test took **35.2–36.5 ms** to list and reconcile **1,000 already-ready sessions** in each of five passes. The median was 36.1 ms. All five passes completed without reconciliation errors.

The test used a temporary file-backed SQLite database, the instrumented store, the real [work queue](../orchestrator/internal/controller/queue.go) with four consumers, and the [Kubernetes runtime](../orchestrator/internal/runtime/kubernetes/runtime.go) with a prefilled informer cache. Each cached pod already matched its recorded worker UID and had a ready condition and pod IP. Timing began after setup and ended when the queue processed all 1,000 sessions.

This measures the cost of checking unchanged state. It excludes cache synchronization, Kubernetes API calls, pod startup, agent execution, concurrent writes, browser traffic and worker reports. **The maximum number of active agents remains unmeasured.** Four consumers cap simultaneous reconciliation attempts. They do not hold a slot for each running agent.

### Worker capacity on kind

The local cluster had one eligible worker node when measured. New workers use the [chart's resource requests](../orchestrator/helm/values.yaml). Divide each remaining resource by the corresponding request, round down and take the smallest result.

| Resource | Remaining after existing requests | Per worker | Additional pods |
| --- | ---: | ---: | ---: |
| CPU | 7,690 millicores | 100 millicores | 76 |
| Memory | ~7,084 MiB | 256 MiB | 27 |
| Pod slots | 102 | 1 | 102 |

The resulting **27 pods** is a scheduling estimate for that snapshot. Each worker can use up to 2 GiB of RAM and two CPUs. Docker shares its roughly 8 GiB across the kind nodes and other containers. Several system pods reserve no memory. Measure actual memory use, CPU throttling and disk pressure before choosing a concurrency limit.

Adding worker nodes requires the `agenty.local/worker=true` label, enough storage, and a credential source on every eligible node. The current Codex bootstrap reads a node-local file. Local session volumes can also pin a restarted worker to the original node. Test volume reattachment and credential availability before relying on cross-node recovery.

## Tuning bottlenecks

| Symptom | Current behavior | Proposed change |
| --- | --- | --- |
| New pods appear slowly during bursts | Shard watches share one Kubernetes client per controller with 20 requests per second and a burst of 40. A cold start can require pod, Service and claim lookups plus claim and pod creation. | Measure client throttling separately from scheduling and image pull time. Make client QPS, burst and queue concurrency configurable. Cap outstanding starts and budget API traffic across replicas. |
| Session updates slow down | Each API replica with subscribers loads one [session summary](../orchestrator/internal/api/events.go) per change and shares it with local browsers. Slow subscribers reconnect for a snapshot. | Measure notification delay and coalesce bursts for the same session if necessary. |
| Writes or snapshots delay requests | Each browser reconnect loads the signed-in owner’s sessions. | Measure store latency and snapshot size. Page older stopped sessions, then tune database connections. |
| Live chat saturates the process | The coordinator proxies worker HTTP and server-sent events (SSE). | Track open streams, bytes per second, memory and file descriptors. Scale API replicas independently of lifecycle work. |

Tune one limit at a time. Increasing queue concurrency while the Kubernetes client is throttled can simply move the wait into the client. Each replica can open ten pooled connections per database by default. The history instance has its own `history.postgres.poolSize` and `history.postgres.maxConnections`. For the control instance, use the following settings. Set `postgres.poolSize` to adjust this limit per process and `postgres.maxConnections` to adjust the server limit. The control database also needs one dedicated listener per replica. Reconnecting a controller listener triggers a scan of all its owned shards. Budget connections for rolling upgrades as well.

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
