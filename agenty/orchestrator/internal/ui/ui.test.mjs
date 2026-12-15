import assert from "node:assert/strict";
import test from "node:test";
import { readFileSync } from "node:fs";
import { create, submit, action } from "./api.js";
import { state, currentSession, updateSessions, sessionCost, terminalNotice, firstTitle, failures, questionAnswers } from "./state.js";
import { submissions, submissionFor, retryKey, setAccount } from "./submissions.js";
import { listen, stoppedHistory } from "./streams.js";

test("the UI sends the selected profile without permission overrides", async t => {
  t.mock.method(globalThis, "fetch", async (path, options) => {
    assert.equal(path, "/api/sessions");
    assert.equal(options.method, "POST");
    assert.deepEqual(JSON.parse(options.body), {
      profile: "team-a", provider: "codex", model: "example",
    });
    return Response.json({ id: "new" });
  });
  const session = await create({ profile: "team-a", provider: "codex", model: "example", mode: "one-shot", policy: "bypass" });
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
  for (const op of [() => create({provider:"codex"}), () => submit(chat,"hi")]) {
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
  const target = {run_id:"worker", turn_id:17};
  await assert.rejects(action("chat", "interrupt", target));
  assert.deepEqual(JSON.parse(calls.at(-1).body),target);
});

test("a missing snapshot entry hides drafts but keeps ambiguous receipts", async () => {
  state.drafts.set("deleted","task");
  const key = await retryKey("deleted","task");
  updateSessions("snapshot",[]);
  assert.equal(state.drafts.has("deleted"),false);
  assert.equal(await retryKey("deleted","task"), key);
  updateSessions("removed", "deleted");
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
  updateSessions("snapshot", []);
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

test("intervening requests do not abandon ambiguous receipts", async t => {
  const keys = [];
  t.mock.method(globalThis, "fetch", async (_, opts) => {
    keys.push(opts.headers["Idempotency-Key"]);
    if (keys.length % 3 === 1) throw Error("lost response");
    return Response.json({ id: "ok" });
  });
  for (const send of [
    model => create({ provider: "codex", model }),
    text => submit({ id: "interactive", mode: "interactive" }, text),
  ]) {
    await assert.rejects(send("A"));
    await send("B");
    await send("A");
    assert.equal(keys.at(-1), keys.at(-3));
    assert.notEqual(keys.at(-1), keys.at(-2));
  }
  const chat = {id: "abandon", mode: "interactive"};
  await assert.rejects(submit(chat, "A"));
  await submit(chat, "A", () => true);
  assert.notEqual(keys.at(-1), keys.at(-2));
});

test("a missed large final answer retries the snapshot before advancing the cursor", async t => {
  const abort = new AbortController();
  let reads = 0;
  t.mock.method(globalThis, "fetch", async path => {
    if (path.endsWith("/events")) {
      return new Response('event: turn.completed\nid: 8\ndata: {"status":"completed","turn_id":2}\n\n');
    }
    if (++reads === 2) return new Response("busy", {status: 503});
    return Response.json({ through_event_id: reads === 1 ? 7 : 8 });
  });
  await listen("s", abort.signal, {
    onSnapshot(data) { if (data.through_event_id === 8) abort.abort(); },
    onConnection() {}, onEvent: assert.fail, onError(error) { assert.equal(error.status, 503); },
  });
  assert.equal(reads, 3);
});

test("a closed list stream is replaced while a connecting stream is left alone", async t => {
  const { watchSessions } = await import("./streams.js");
  const instances = [];
  globalThis.EventSource = class {
    static CLOSED = 2;
    constructor() { instances.push(this); }
    addEventListener(kind, fn) { this[kind] = fn; }
    close() {}
  };
  t.after(() => { delete globalThis.EventSource; });
  const scheduled = [];
  t.mock.method(globalThis, "setTimeout", callback => scheduled.push(callback));
  const updates = [];
  const listener = watchSessions(kind => updates.push(kind), () => {});
  instances[0].readyState = 0;
  instances[0].onerror();
  assert.equal(scheduled.length, 0);
  instances[0].readyState = 2;
  instances[0].onerror();
  instances[0].onerror();
  assert.equal(scheduled.length, 1);
  scheduled[0]();
  instances[1].snapshot({ data: "[]" });
  instances[0].profiles({ data: '[{"id":"expired"}]' });
  instances[1].profiles({ data: "[]" });
  listener.close();
  instances[1].onerror();
  assert.deepEqual(updates, ["snapshot", "profiles"]);
  assert.equal(scheduled.length, 1);
});

test("checkbox answers keep additions and radio answers allow overrides", () => {
  const choices = [{ type: "checkbox", value: "one", checked: true }];
  assert.deepEqual(questionAnswers(choices, "two"), ["one", "two"]);
  choices[0].type = "radio";
  assert.deepEqual(questionAnswers(choices, "two"), ["two"]);
  assert.deepEqual(questionAnswers(choices, ""), ["one"]);
});

test("known failure categories and terminal receipts follow the worker contract", () => {
  const fixture = new URL("../../../contracts/worker.json", import.meta.url);
  const contract = JSON.parse(readFileSync(fixture, "utf8"));
  assert.deepEqual([...Object.keys(failures), "other"].sort(), contract.errors);
  assert.ok(contract.admission_codes.includes("turn_ended"));
});

test("interactive submissions target the run from the protocol fixture", async t => {
  const fixture = new URL("../../../contracts/worker.json", import.meta.url);
  const { protocol } = JSON.parse(readFileSync(fixture, "utf8"));
  t.mock.method(globalThis, "fetch", async (_, options) => {
    assert.equal(options.headers[protocol.run_header], protocol.interrupt.run_id);
    return Response.json(protocol.receipt, { status: 202 });
  });
  await submit({id:"wire", mode:"interactive", run:{id:"run"}}, "hello");
});

test("a new login only recovers retries from the same account", async t => {
  const saved = new Map();
  const original = globalThis.sessionStorage;
  globalThis.sessionStorage = {
    getItem: key => saved.get(key) ?? null,
    setItem: (key, value) => saved.set(key, value),
  };
  t.after(() => { globalThis.sessionStorage = original; });
  setAccount("alice");
  const key = await retryKey("create", "same request");
  setAccount("bob");
  assert.notEqual(await retryKey("create", "same request"), key);
  setAccount("alice");
  assert.equal(await retryKey("create", "same request"), key);
});

test("only a first definite rejection clears an outstanding request", async t => {
  const keys = [];
  const outcomes = [403, 503, 409, 200];
  t.mock.method(globalThis, "fetch", async (_, options) => {
    keys.push(options.headers["Idempotency-Key"]);
    return Response.json({}, {status: outcomes.shift()});
  });
  const send = () => submit({id: "rejected", run: {id: "run"}}, "hello");
  for (let i = 0; i < 3; i++) await assert.rejects(send);
  await send();
  assert.notEqual(keys[0], keys[1]);
  assert.equal(keys[1], keys[2]);
  assert.equal(keys[2], keys[3]);
});

test("worker stream failures report a reconnect or redirect to sign in", async t => {
  const redirects = [];
  globalThis.location = { replace: path => redirects.push(path) };
  t.after(() => { delete globalThis.location; });
  for (const status of [502, 401]) {
    const abort = new AbortController();
    const errors = [];
    t.mock.method(globalThis, "fetch", async path => path.endsWith("/messages")
      ? Response.json({ through_event_id: 12 }) : new Response("offline", {status}));
    await listen("s", abort.signal, {
      onSnapshot() {}, onEvent: assert.fail, onConnection() {},
      onError(error) { errors.push(error.status); abort.abort(); },
    });
    assert.deepEqual(errors, [status]);
  }
  assert.deepEqual(redirects, ["/agenty/"]);
});

test("stopped history renews an expired reader at most once", async t => {
  t.mock.method(globalThis, "setTimeout", callback => queueMicrotask(callback));
  for (const status of [200, 409]) {
    const codes = [202, 503, 409, 202, status];
    const paths = [];
    t.mock.method(globalThis, "fetch", async path => {
      paths.push(path.split("/").pop());
      return Response.json({}, { status: codes.shift() });
    });
    const result = stoppedHistory("s", new AbortController().signal);
    if (status === 200) await result;
    else await assert.rejects(result, {status: 409});
    assert.deepEqual(paths, ["history", "messages", "messages", "history", "messages"]);
  }
});

test("failed sessions can be stopped to access preserved history", async t => {
  const elements = {};
  const previous = { selected: state.selected, sessions: state.sessions };
  globalThis.window = {};
  globalThis.document = { getElementById(id) {
    return elements[id] ??= { querySelector: () => ({}) };
  } };
  t.after(() => {
    delete globalThis.document;
    delete globalThis.window;
    Object.assign(state, previous);
  });
  const { updateControls } = await import("./render.js");
  state.selected = "failed";
  state.sessions = [{id: "failed", state: "failed", provider: "codex"}];
  updateControls();
  assert.equal(elements.stop.hidden, false);
  assert.equal(elements.history.hidden, true);
  Object.assign(state.sessions[0], {state: "stopped", history_available: true});
  updateControls();
  assert.equal(elements.stop.hidden, true);
  assert.equal(elements.history.hidden, false);
});
