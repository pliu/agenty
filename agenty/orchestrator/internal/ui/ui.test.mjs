import assert from "node:assert/strict";
import test from "node:test";
import { readFileSync } from "node:fs";
import { create, submit, action } from "./api.js";
import { state, currentSession, updateSessions, sessionCost, terminalNotice, firstTitle } from "./state.js";
import { submissions, submissionFor } from "./submissions.js";
import { listen } from "./streams.js";

test("the UI creates only interactive sessions with approvals enabled", async t => {
  t.mock.method(globalThis, "fetch", async (path, options) => {
    assert.equal(path, "/api/sessions");
    assert.equal(options.method, "POST");
    assert.deepEqual(JSON.parse(options.body), {
      provider: "codex", model: "example", mode: "interactive", policy: "ask",
    });
    return Response.json({ id: "new" });
  });
  const session = await create({ provider: "codex", model: "example", mode: "one-shot", policy: "bypass" });
  assert.equal(session.id, "new");
});

test("session changes preserve drafts and retry keys until removal", () => {
  state.selected = "a";
  updateSessions("snapshot", [{ id: "a", state: "starting" }]);
  state.drafts.set("a", "prompt");
  const first = submissionFor("a", "prompt");
  updateSessions("session", { id: "a", state: "ready" });
  assert.equal(currentSession().state, "ready");
  assert.equal(submissionFor("a", "prompt").key, first.key);
  assert.notEqual(submissionFor("a", "different").key, first.key);
  updateSessions("removed", "a");
  assert.equal(currentSession(), undefined);
  assert.equal(state.drafts.size, 0);
  assert.equal(submissions.size, 0);
});

test("a worker stream starts after the transcript cursor and decodes split frames", async t => {
  const abort = new AbortController();
  const received = [];
  const requests = [];
  t.mock.method(globalThis, "fetch", async (path, options) => {
    requests.push(path);
    if (path.endsWith("/messages")) return Response.json({ through_event_id: 41 });
    assert.equal(options.headers["Last-Event-ID"], "41");
    const stream = new ReadableStream({
      start(controller) {
        for (const part of ["id: 42\r\nevent: turn.com", "pleted\r\ndata: {\"turn_id\":1}\r\n\r\n"]) {
          controller.enqueue(new TextEncoder().encode(part));
        }
        controller.close();
      },
    });
    return new Response(stream);
  });
  await listen("a", abort.signal, {
    onSnapshot(snapshot) { received.push(snapshot.through_event_id); },
    onConnection(online) { received.push(online); },
    onEvent(kind, data) {
      received.push([kind, data.turn_id]);
      abort.abort();
    },
    onError(error) { throw error; },
  });
  assert.deepEqual(requests, ["/api/sessions/a/messages", "/api/sessions/a/events"]);
  assert.deepEqual(received, [41, true, ["turn.completed", 1]]);
});

test("stopped sessions retain their coordinator estimate and distinguish missing prices", () => {
  const session = {id: "stopped", state: "stopped", estimated_cost_usd: 1.23};
  assert.equal(sessionCost(session), "Est. $1.23");
  assert.equal(sessionCost({...session, cost_partial: true}), "Est. $1.23 (partial)");
  assert.equal(sessionCost({estimated_cost_usd: 0.000001}), "Est. <$0.0001");
  assert.equal(sessionCost({estimated_cost_usd: 0}), "Est. $0.00");
  assert.equal(sessionCost({estimated_cost_usd: null, cost_partial: true}), "Cost unavailable");
  assert.equal(sessionCost({}), "");
});

test("ambiguous creation and prompt retries keep the original key", async t => {
  const calls = [];
  t.mock.method(globalThis, "fetch", async (url, options) => {
    calls.push({url, ...options});
    if (calls.length % 2 === 1) throw Error("lost response");
    return Response.json({id: "new"});
  });
  const chat = {id: "chat", mode: "interactive", run: {id: "worker"}};
  for (const op of [() => create({provider:"codex"}), () => submit(chat,"hi"),
                    () => submit({...chat, mode:"one-shot"},"hi")]) {
    for (let i = 0; i < 2; i++) {
      await assert.rejects(op, /lost response/);
      await op();
      const key = calls.at(-1).headers["Idempotency-Key"];
      assert.ok(key);
      assert.equal(key, calls.at(-2).headers["Idempotency-Key"]);
      if (i) assert.notEqual(key, calls.at(-3).headers["Idempotency-Key"]);
    }
  }
  assert.equal(calls[4].url,"/api/sessions/chat/messages");
  assert.equal(calls[4].headers["Agenty-Run-ID"],"worker");
  assert.equal(calls[8].url,"/api/sessions/chat/runs");
  const target = {run_id:"worker", turn_id:17};
  await assert.rejects(action("chat", "interrupt", target));
  assert.deepEqual(JSON.parse(calls.at(-1).body),target);
});

test("reconnecting after deletion prunes drafts and submission keys", () => {
  state.drafts.set("deleted","task");
  submissionFor("deleted","task");
  updateSessions("snapshot",[]);
  assert.equal(state.drafts.has("deleted"),false);
  assert.equal(submissions.has("deleted"),false);
});

test("failed, interrupted and empty replies have safe notices", () => {
  assert.match(terminalNotice({status:"failed", failure:"authentication"}),/Authentication/);
  assert.match(terminalNotice({status:"interrupted"}),/interrupted/);
  assert.match(terminalNotice({status:"completed"}),/No final answer/);
  assert.doesNotMatch(terminalNotice({status:"failed",failure:"sensitive"}),/sensitive/);
});

test("automatic titles follow the shared Unicode length limit", () => {
  const fixture = new URL("../../../contracts/worker.json", import.meta.url);
  const { max_title_runes: limit } = JSON.parse(readFileSync(fixture, "utf8"));
  assert.equal(firstTitle(" 🚀".repeat(limit)), ("🚀 ").repeat(limit / 2));
});

test("a reload recovers a retry key without storing the prompt", async t => {
  const storage = {
    getItem(key) { return this[key] ?? null; },
    setItem(key, value) { this[key] = value; },
    removeItem(key) { delete this[key]; },
  };
  Object.defineProperty(globalThis, "sessionStorage", {value: storage, configurable: true});
  t.after(() => { delete globalThis.sessionStorage; });
  const session = {id: "reload", mode: "interactive", run: {id: "old"}};
  const keys = [];
  t.mock.method(globalThis, "fetch", async (_url, options) => {
    keys.push(options.headers["Idempotency-Key"]);
    if (keys.length === 1) throw Error("lost response");
    return Response.json({turn_id: 11});
  });
  await assert.rejects(submit(session, "private prompt"));
  submissions.clear();
  assert.doesNotMatch(JSON.stringify(storage), /private prompt/);
  updateSessions("snapshot", [session]);
  await submit({...session, run: {id: "new"}}, "private prompt");
  assert.equal(keys[0], keys[1]);
  assert.equal(JSON.stringify(storage), "{}");
});

test("a terminal receipt keeps the draft and allows an intentional new send", async t => {
  const keys = [];
  const session = {id: "retry", mode: "interactive", run: {id: "run"}};
  t.mock.method(globalThis, "fetch", async (_, options) => {
    keys.push(options.headers["Idempotency-Key"]);
    if (keys.length === 1) return new Response("Unavailable", {status: 502});
    if (keys.length === 2) return Response.json({
      code: "turn_ended", status: "failed", turn_id: 2, message: "Check history",
    }, {status: 409});
    return Response.json({turn_id: 9}, {status: 202});
  });
  await assert.rejects(submit(session, "task"), /Unavailable/);
  await assert.rejects(submit(session, "task"), /Check history/);
  assert.equal(keys[0], keys[1]);
  await submit(session, "task");
  assert.notEqual(keys[1], keys[2]);
});
