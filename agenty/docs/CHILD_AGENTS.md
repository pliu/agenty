# Proposal for calling child agents

**Status** — Design only. Today the [session API](../orchestrator/README.md#session-api) authenticates humans and exposes delegated interactive sessions. The coordinator already handles [one-shot dispatch](ARCHITECTURE.md#one-shot-dispatch) internally. This proposal adds a narrow, authenticated API for agents.

## What the parent sees

Give Claude and Codex the same three tools. A shared Model Context Protocol (MCP) server could expose them to both providers.

| Tool | Behavior |
| --- | --- |
| `run_child(profile, prompt, wait_seconds)` | Launch one child. Return its final answer if ready within the wait, otherwise return a call ID. Set the wait to zero for immediate submission. |
| `get_child_result(call_id)` | Retrieve the current status or the saved final answer for that call. |
| `cancel_child(call_id)` | Request cancellation of the specific child run. |

For example, a Team A incident investigator can launch a log analyst and a metrics analyst in parallel, collect both results and compare them. Each answer arrives as a tool result in the parent's current turn. Agenty does not inject a new user message.

The parent always calls Agenty. The child needs no inbound connection from its parent, no callback URL and no shared filesystem. A result remains available after the child pod exits.

## Proposed internal API

1. The worker tool persists an idempotency key before submitting the task. It authenticates using the [current parent workload](AGENT_PERMISSIONS.md#how-a-worker-proves-its-identity). Agenty derives the parent identity and namespace.

   ```http
   POST /internal/agent/calls
   Idempotency-Key: d0ab42
   Content-Type: application/json

   {"profile":"log-analyst","prompt":"Summarize payment failures in the last 15 minutes."}
   ```

2. Agenty authorizes the call, creates a fresh one-shot child and returns HTTP 202 with an opaque receipt. The ID identifies the call. Possession of the ID grants no access.

   ```json
   {"call_id":"c17","status":"queued"}
   ```

3. The tool requests `GET /internal/agent/calls/c17/result`. While pending, return HTTP 202 with a status and `Retry-After`. Start with bounded polling and backoff. A local wait timeout returns the receipt to the parent and leaves the child running.

4. Once complete, return HTTP 200 with the saved result. Repeated reads return the same output while authorization and retention permit.

   ```json
   {
     "call_id": "c17",
     "status": "completed",
     "output": "Most payment failures were upstream timeouts between 10:02 and 10:06 UTC."
   }
   ```

Return a terminal failure, cancellation or interruption with a safe reason and no successful output. Report a temporary storage outage as retryable. Return 404 for unknown or inaccessible calls. Never resubmit work to recover a missing answer.

### Cancellation

`POST /internal/agent/calls/c17/cancel` checks cancellation permission and targets the run bound to the call. Record the cancellation request only if that run is still active. A repeated request is safe. If completion won the race, preserve its result. A delayed cancellation must never stop a later run in the same session. The parent can check the final outcome with `get_child_result`.

## Where the result lives

| Store | Responsibility |
| --- | --- |
| Control PostgreSQL | Call ID, parent session and originating run, child session and exact run, authorization binding, idempotency key and request digest. Reuse the existing run status and admitted turn ID. |
| History PostgreSQL | Child prompt, terminal status and final reply in the existing [turn row](../orchestrator/internal/storage/postgres/history.sql). |

Create the call binding, child session and queued run in one control transaction. Scope the key to the parent session. A retry with the same key and payload returns the existing call after authorization. Reject a different payload with the same key. The existing [one-shot submission](../orchestrator/internal/session/oneshot.go) handles retries within a session. A call also needs to deduplicate creation of that session.

Read status from the bound child run. On success, look up one completed turn by child session ID, run ID and turn ID. Add a targeted history query instead of loading the [whole transcript](../orchestrator/internal/api/history.go). A follow-up in the child session must never change a previous call's answer. Do not copy reply bodies into control PostgreSQL.

The two stores can become consistent at different times. Wait for both a successful run and a matching completed turn. An empty saved reply is valid. If the receipt is missing, reconcile it against the one-shot admission key. Bound reconciliation time and surface an unavailable result if the records cannot be matched. Never fall back to the latest message. Retain child results through the advertised retrieval window, subject to explicit deletion.

## Permission boundaries

- Check separate actions for launching the child profile, reading the call result and cancelling the call. An allowed caller gets no implicit permission to list child sessions, inspect history, follow tool events, approve requests or continue the child.
- Initially allow one level of children within the same namespace. Require an explicit profile allowlist, a deadline and limits on concurrent children, total calls and cost. Give every child a fresh identity and workspace.
- A delegated child inherits at most the intersection of the parent's effective permissions and the child's limits. Recheck temporary parent grants and revocation during execution. A static child has its own authority. Invoking a more privileged debugger could reveal restricted data through its answer. Initially deny such calls unless a separately reviewed operation constrains both inputs and released output. A free-form summary is insufficient protection.
- Check that the child's answer may enter the parent conversation and be seen by its readers. Treat returned text as untrusted tool data. Never use it to authorize another operation.
- Reauthorize every read against the live parent binding. Stop or revocation invalidates the old worker immediately in Agenty and requests cancellation of unfinished children. A replacement worker in the same parent session may recover an existing receipt after fresh authorization. Never restore expired grants or automatically rerun the child.

## Acceptance checks

Verify a lost launch response creates only one child, an unrelated worker cannot read the result, and a parent can retrieve the original answer after the child stops. Test parallel calls finishing out of order, cancellation racing completion, a later child follow-up, a replaced parent pod, revoked access, a missing turn, a history outage and a deadline. Confirm workers cannot connect directly to one another.
