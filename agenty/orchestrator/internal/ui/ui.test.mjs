import assert from "node:assert/strict";
import test from "node:test";
import { state, currentSession, updateSessions, submissionFor } from "./state.js";
import { listen } from "./streams.js";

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
  assert.equal(state.submissions.size, 0);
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
