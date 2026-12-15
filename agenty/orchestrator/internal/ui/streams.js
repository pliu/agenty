import { request, sessionURL, sessionsURL, snapshot } from "./api.js";

export function watchSessions(onUpdate, onConnection) {
  let events, timer, failures = 0;
  function connect() {
    const source = events = new EventSource(sessionsURL + "/events");
    source.onerror = () => {
      if (events !== source) return;
      onConnection(false);
      if (source.readyState !== EventSource.CLOSED) return;
      events = null;
      const delay = Math.min(10000, 500 * 2 ** failures++);
      timer = setTimeout(connect, delay * (0.8 + Math.random() * 0.2));
    };
    for (const kind of ["snapshot", "profiles", "session", "removed"]) {
      source.addEventListener(kind, event => {
        if (source !== events) return;
        onUpdate(kind, JSON.parse(event.data));
        if (kind === "snapshot") {
          failures = 0;
          onConnection(true);
        }
      });
    }
  }
  connect();
  return { close() { clearTimeout(timer); events?.close(); events = null; } };
}

async function readEvents(response, signal, onEvent) {
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  let buffer = "";
  let event = "";
  let id = "";
  let data = [];
  try {
    while (!signal.aborted) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += value;
      let end;
      while ((end = buffer.indexOf("\n")) >= 0) {
        const line = buffer.slice(0, end).replace(/\r$/, "");
        buffer = buffer.slice(end + 1);
        if (!line) {
          if (data.length && onEvent(event, id, JSON.parse(data.join("\n"))) === false) return;
          event = "";
          id = "";
          data = [];
          continue;
        }
        const colon = line.indexOf(":");
        if (colon <= 0) continue;
        const field = line.slice(0, colon);
        const value = line.slice(colon + 1).replace(/^ /, "");
        if (field === "event") event = value;
        if (field === "id") id = value;
        if (field === "data") data.push(value);
      }
    }
  } finally {
    await reader.cancel().catch(() => {});
  }
}

export async function listen(id, signal, { onSnapshot, onEvent, onConnection, onError }) {
  const base = sessionURL(id);
  let cursor;
  while (!signal.aborted) {
    try {
      if (cursor === undefined) {
        const transcript = await snapshot(id, signal);
        if (signal.aborted) break;
        onSnapshot(transcript);
        cursor = String(transcript.through_event_id);
      }
      const response = await request(base + "/events", { signal, headers: { "Last-Event-ID": cursor } });
      if (signal.aborted) break;
      onConnection(true);
      await readEvents(response, signal, (event, eventID, data) => {
        if (signal.aborted) return false;
        if (event === "snapshot.required" ||
            (event === "turn.completed" && data.status === "completed" && data.result === undefined)) {
          cursor = undefined;
          return false;
        }
        onEvent(event, data);
        if (eventID) cursor = eventID;
      });
      if (cursor === undefined && !signal.aborted) {
        onConnection(false);
        continue;
      }
    } catch (error) {
      if (signal.aborted) break;
      if (error.status === 409 && cursor !== undefined) {
        cursor = undefined;
      } else {
        onError(error);
        if (error.status === 401) {
          onConnection(false);
          return;
        }
      }
    }
    if (signal.aborted) break;
    onConnection(false);
    await new Promise(resolve => setTimeout(resolve, cursor === undefined ? 350 : 900));
  }
}

export async function stoppedHistory(id, signal) {
  let requested = false, renewed = false;
  for (let attempt = 0; attempt < 90; attempt++) {
    signal.throwIfAborted();
    try {
      if (!requested) {
        await request(sessionURL(id) + "/history", { method: "POST", signal });
        requested = true;
      }
      return await snapshot(id, signal);
    } catch (error) {
      if (signal.aborted) throw error;
      // The previous reader can expire between admission and the snapshot.
      // POST checks the session is still stopped. Never loop on a conflict.
      if (requested && !renewed && error.status === 409) {
        requested = false;
        renewed = true;
        continue;
      }
      if (![502, 503, 504].includes(error.status)) throw error;
      await new Promise(resolve => setTimeout(resolve, 1000));
    }
  }
  throw Error("History reader timed out. Try again.");
}

// Own selection, cancellation and retries together. Runs can change without
// the selected session changing during recovery.
export function conversation(callbacks) {
  let active;
  function close() {
    active?.abort();
    active = undefined;
    callbacks.onClose();
    callbacks.onConnection(false);
  }
  function select(session) {
    if (active && (active.id !== session?.id || active.run !== session?.run?.id ||
        active.state !== session?.state)) close();
    if (session?.state === "ready" && !active) {
      active = start(session);
      listen(session.id, active.signal, callbacks);
    }
  }
  function start(session) {
    return Object.assign(new AbortController(), { id: session.id, run: session.run?.id, state: session.state });
  }
  async function history(session) {
    close();
    const reader = active = start(session);
    try {
      const transcript = await stoppedHistory(session.id, reader.signal);
      if (active === reader) callbacks.onSnapshot(transcript);
    } catch (error) {
      if (!reader.signal.aborted) throw error;
    } finally {
      if (active === reader) active = undefined;
    }
  }
  return { select, history, close };
}
