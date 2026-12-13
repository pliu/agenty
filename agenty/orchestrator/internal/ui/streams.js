import { sessionURL, sessionsURL, snapshot } from "./api.js";

export function watchSessions(onUpdate, onConnection) {
  const events = new EventSource(sessionsURL + "/events");
  events.onerror = () => onConnection(false);
  for (const kind of ["snapshot", "session", "removed"]) {
    events.addEventListener(kind, event => {
      if (kind === "snapshot") onConnection(true);
      onUpdate(kind, JSON.parse(event.data));
    });
  }
  return events;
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
      const response = await fetch(base + "/events", { signal, headers: { "Last-Event-ID": cursor } });
      if (!response.ok) {
        await response.body.cancel();
        if (response.status === 409) cursor = undefined;
      } else {
        if (signal.aborted) break;
        onConnection(true);
        await readEvents(response, signal, (event, eventID, data) => {
          if (signal.aborted) return false;
          if (event === "snapshot.required") {
            cursor = undefined;
            return false;
          }
          onEvent(event, data);
          if (eventID) cursor = eventID;
        });
      }
    } catch (error) {
      if (!signal.aborted) onError(error);
    }
    if (signal.aborted) break;
    onConnection(false);
    await new Promise(resolve => setTimeout(resolve, 900));
  }
}
