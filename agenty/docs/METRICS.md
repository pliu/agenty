# Agenty metrics

## Scraping and queries

The [kind monitoring stack](../../kind/README.md#monitoring-and-alert-routing) discovers the [API](../orchestrator/helm/templates/service.yaml) and [controller](../orchestrator/helm/templates/controller-service.yaml) Services through their `prometheus.io/scrape: "true"` and `prometheus.io/path: /metrics` annotations. The Prometheus chart supplies the discovery job, so the coordinator chart needs no ServiceMonitor.

Each API replica exports the full persisted session population. Use `max` to avoid double counting that gauge. Counters are local to each replica. Run these queries individually in [Prometheus](http://127.0.0.1:8080/prometheus/query) after a few turns.

```promql
max by (provider, mode, state) (agenty_sessions)
sum by (provider, model, mode, outcome) (agenty_turns_total)
sum by (provider, model, type) (agenty_tokens_total)
```

To inspect raw application, Go runtime and process metrics, run `kubectl -n agenty port-forward svc/agenty-coordinator 18080:80` and open [the metrics endpoint](http://127.0.0.1:18080/metrics).

## Session cost

The coordinator stores a running USD estimate for each session alongside its metadata. The session list, detail API and live session events include `estimated_cost_usd` and `cost_partial`. The browser displays the same estimate for active and stopped sessions. A null value means no estimate is available. A partial value means some reported usage could not be priced or earlier activity predates tracking.

Stopping or replacing a worker preserves the total. Deleting the session removes it. Prometheus keeps aggregate token counters by model and token type.

- Claude workers forward the [SDK's cumulative USD estimate](https://code.claude.com/docs/en/agent-sdk/cost-tracking). The coordinator adds the increase from each cumulative reading. A decrease may represent a reset or partially restored history. In that case the coordinator retains the previous estimate, marks it partial, and counts subsequent increases from the lower baseline. Spend during the reset itself is uncertain.
- Codex workers report disjoint token counts. The coordinator prices each turn using the resolved models and the [rate table](../orchestrator/internal/pricing/cost.go). Rates use [standard short-context API pricing](https://developers.openai.com/api/docs/pricing), with 30-minute cache writes where supported, and output pricing for reasoning tokens. An explicit zero token count costs zero. Missing counts or nonzero tokens without a known price mark the estimate partial. Previously priced spend remains visible. A session without any priced usage shows “Cost unavailable” after an incomplete report. Update the table and rebuild the coordinator when prices change. Stored amounts keep their original rates.

Use estimates to compare workloads. Actual subscription charges, special service tiers, long-context adjustments and separate tool fees can differ. An abrupt worker loss or exhausted delivery retries can leave unreported usage out of the estimate. Earlier Codex turns cannot be reconstructed from aggregate Prometheus counters.

## Turns

The worker starts timing each [turn](ARCHITECTURE.md#session-lifecycle) after provisioning. The worker pauses its clock while any question or approval is pending. Overlapping waits count once. This also pauses any parallel tool measurements.

| Metric | Meaning |
| --- | --- |
| `agenty_turns_total` | Terminal turns by provider, model, mode and outcome. The provider determines the outcome. |
| `agenty_turn_duration_seconds` | Active duration by provider, model and mode, including failed and interrupted turns. |
| `agenty_time_to_first_response_seconds` | Active time to first assistant text. A final reply counts if no text streamed. Turns without text have no observation. |
| `agenty_tokens_total` | Tokens by provider, model and type. Input and output exclude separately counted cache reads, cache writes and reasoning where the provider reports them. |
| `agenty_tool_calls_total` | Calls by provider, tool category and outcome. Unfinished calls count as interrupted. |
| `agenty_tool_duration_seconds` | Observed time between tool start and result, grouped by provider and tool category. |
| `agenty_provider_errors_total` | Affected turns counted once per provider and error category. Filter with `agenty_provider_errors_total{reason="rate_limit"}` for rate limits. |

Claude reports cumulative usage by model. The first turn after resuming uses deduplicated assistant messages or turn totals so restored usage is excluded. Codex reports thread totals and last-request counts separately from model selection. Malformed totals leave the previous baseline intact. After a turn with no usable usage update, the next turn starts from its last-request counts. The worker allows up to 250 ms for late usage before sending its report. The next completion or shutdown ends the wait early. A late update tagged for the previous turn can still correct its counts and the next turn’s baseline. If the previous report was already sent or the new turn has observed usage, the worker flags uncertain attribution as partial. The worker uses the thread's resolved model and follows reroute events. Attribution is approximate when multiple models contribute between usage updates. Unavailable usage is omitted. Model labels are limited to 64 distinct names per coordinator process, with `unknown` for missing or invalid names and `other` for overflow.

## Coordinator

| Metric | Meaning |
| --- | --- |
| `agenty_sessions` | Current persisted session counts by provider, mode and state. Empty groups have no series. |
| `agenty_sessions_created_total` | Newly created sessions by provider and mode, excluding creation retries. |
| `agenty_worker_startup_duration_seconds` | Start request to first readiness by provider and mode. |
| `agenty_worker_startup_failures_total` | Failed startup attempts by provider and reason. |
| `agenty_worker_restarts_total` | Automatic replacements after interruption by provider and reason. |
| `agenty_worker_recovery_duration_seconds` | Observed interruption to replacement readiness, including retry delays across controller handoffs. |
| `agenty_reconcile_queue_depth` | Sessions queued or waiting for a shared reconciliation slot. Delayed retries and active work are excluded. |
| `agenty_reconcile_duration_seconds`, `agenty_reconcile_errors_total`, `agenty_reconcile_retries_total` | Processing time, failed attempts and retries processed. |
| `agenty_storage_operation_duration_seconds`, `agenty_storage_errors_total` | Store latency and unexpected failures by operation. The `dispatch` operation counts database and lock time. Time spent waiting on worker HTTP and worker rejections are excluded from database latency and error counts. |
| `agenty_http_requests_total`, `agenty_http_request_duration_seconds` | Requests by route pattern and response code, latency by route. Closed event streams count as requests and are excluded from latency. |
| `agenty_sse_connections` | Open coordinator and proxied worker event streams. |

## Delivery and limits

Workers send ordered summaries to `POST /internal/turns/{sessionID}`. The coordinator checks the run and pod identities, then updates the cost estimate and advances the per-run turn cursor in one transaction before counting the report. Each worker includes the previous turn ID from its session history. Turn IDs are event positions, so ordinary gaps in their numeric values are expected. A mismatch against the last accepted report marks an incremental estimate partial, including across worker replacements. A clean exit, including graceful termination, includes the last turn ID so an observed exit can reveal a missing final report. A user Stop after readiness marks cost partial if Kubernetes removes the pod before the controller can see that evidence. If both the report and exit evidence are lost, the gap may remain undetected until a subsequent turn. Retries leave both the estimate and counters unchanged. These checks assume a trusted cluster. Both the reporting endpoint and `GET /metrics` stay internal to the cluster. Prompts, replies, raw errors and tool arguments stay out of reports. Session, run and pod IDs are never application metric labels.

API replicas expose HTTP, session and turn metrics. Controller replicas expose queue and worker lifecycle metrics. Both expose storage and runtime metrics. Counters and histograms reset on coordinator restart. Use `rate` or `increase` across restarts. A completed report remains observable after the worker exits. Reporting is best effort. A forced pod kill, a prolonged outage, or a restart before a scrape can lose observations. Each worker queues up to 64 reports, records up to 2,048 tool calls per turn and retries delivery twice. No reporting failure triggers a prompt replay.
