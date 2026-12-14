import * as api from "./api.js";
import { listen, watchSessions } from "./streams.js";
import { state, currentSession, providerName, firstTitle, updateSessions } from "./state.js";
import {
  clearTranscript, element, renderMessage, renderProviders, renderRequest,
  renderSessions, renderTranscript, showError, updateControls,
} from "./render.js";

function syncSelection() {
  renderSessions();
  const session = currentSession();
  if (!session && !state.drafts.has(state.selected)) element("prompt").value = "";
  if (!session || (session.mode !== "one-shot" && session.state === "stopped")) {
    clearTranscript();
    state.turn = null;
  }
  if (state.connection && (session?.state !== "ready" || state.connection.runID !== session.run?.id)) {
    state.connection.abort();
    state.connection = undefined;
    state.connected = false;
    state.turn = null;
    element("requests").replaceChildren();
    updateControls();
  }
  if (session?.state === "ready" && !state.connection) {
    const controller = new AbortController();
    controller.runID = session.run?.id;
    state.connection = controller;
    listen(session.id, controller.signal, {
      onSnapshot(snapshot) {
        clearTranscript();
        state.turn = snapshot.messages.find(item => item.status === "running")?.turn_id ?? null;
        renderTranscript(snapshot.messages);
        for (const item of snapshot.requests) if (item.status === "pending") renderRequest(item, respond);
      },
      onEvent: acceptEvent,
      onConnection(online) {
        state.connected = online;
        if (online && element("error").textContent === "Connecting to worker…") showError();
        updateControls();
      },
      onError() { showError("Connecting to worker…"); },
    });
  }
}

function selectSession() {
  const id = location.hash.slice(1);
  if (state.selected !== id) {
    state.connection?.abort();
    state.connection = undefined;
    state.connected = false;
    state.selected = id;
    element("prompt").value = state.drafts.get(id) || "";
    state.turn = null;
    clearTranscript();
    showError();
  }
  syncSelection();
}

async function loadCompletedMessage(turnID, controller) {
  try {
    const snapshot = await api.snapshot(state.selected, controller.signal);
    if (state.connection === controller) {
      renderTranscript(snapshot.messages.filter(message => message.turn_id === turnID && message.role === "assistant"));
    }
  } catch (error) {
    if (state.connection === controller) showError(error.message);
  }
}

async function respond(form, id, body) {
  const sessionID = state.selected;
  const buttons = form.querySelectorAll("button");
  buttons.forEach(button => button.disabled = true);
  try {
    await api.answer(sessionID, id, body);
    form.remove();
    if (state.selected === sessionID) showError();
  } catch (error) {
    buttons.forEach(button => button.disabled = false);
    if (state.selected === sessionID) showError(error.message);
  }
}

function acceptEvent(event, data) {
  const id = data.turn_id;
  switch (event) {
    case "turn.started":
      state.turn = id;
      renderMessage({ id: id + ":user", role: "user", text: data.text });
      break;
    case "turn.completed": {
      if (data.status === "completed" && data.result === undefined && state.connection) {
        loadCompletedMessage(id, state.connection);
      } else {
        renderTranscript([{ id: id + ":assistant", turn_id: id, role: "assistant",
          status: data.status, text: data.result, failure: data.failure }]);
      }
      if (state.turn === id) state.turn = null;
      break;
    }
    case "input.requested":
      renderRequest(data, respond);
      break;
    case "input.resolved":
      document.getElementById("request-" + data.id)?.remove();
      break;
  }
  updateControls();
}

element("create").onsubmit = async event => {
  event.preventDefault();
  const button = element("create").querySelector("button");
  button.disabled = true;
  try {
    const session = await api.create({
      provider: element("provider").value, model: element("model").value,
    });
    location.hash = session.id;
  } catch (error) {
    showError(error.message);
  } finally {
    button.disabled = false;
  }
};

element("prompt").oninput = event => {
  if (event.target.value) state.drafts.set(state.selected, event.target.value);
  else state.drafts.delete(state.selected);
};

element("compose").onsubmit = async event => {
  event.preventDefault();
  const id = state.selected;
  const session = currentSession();
  const prompt = element("prompt");
  const text = prompt.value.trim();
  if (!text || !session || state.sending.has(id)) return;
  state.sending.add(id);
  updateControls();
  try {
    await api.submit(session, text);
    if (state.drafts.get(id)?.trim() === text) state.drafts.delete(id);
    if (state.selected === id && prompt.value.trim() === text) {
      prompt.value = "";
      showError();
    }
    if (!session.title && session.mode === "interactive") {
      const title = firstTitle(text);
      try {
        await api.rename(id, title, true);
      } catch {
        if (state.selected === id) showError("Message sent. Could not save the session title.");
      }
    }
  } catch (error) {
    if (state.selected === id) showError(error.message);
  } finally {
    state.sending.delete(id);
    updateControls();
  }
};

element("rename").onclick = async () => {
  const session = currentSession();
  if (!session) return;
  const title = window.prompt("Session title", session.title || providerName(session.provider))?.trim();
  if (!title) return;
  try {
    await api.rename(session.id, title);
  } catch (error) {
    showError(error.message);
  }
};

for (const button of ["stop", "start", "interrupt", "delete"]) {
  element(button).onclick = async () => {
    if (button === "delete" && !window.confirm("Delete this session and its saved history and files?")) return;
    const id = state.selected;
    try {
      const target = button === "interrupt" ? { run_id: currentSession()?.run?.id, turn_id: state.turn } : undefined;
      await api.action(id, button, target);
      if (button === "delete") {
        state.drafts.delete(id);
        if (state.selected === id) location.hash = "";
      }
      if (state.selected === id) showError();
    } catch (error) {
      if (state.selected === id) showError(error.message);
    }
  };
}

window.addEventListener("hashchange", selectSession);
selectSession();
watchSessions((kind, data) => {
  updateSessions(kind, data);
  syncSelection();
}, online => { element("connection-status").hidden = online; });

api.providers().then(providers => {
  state.providers = new Map(providers.map(({ id, name }) => [id, name]));
  renderProviders();
}).catch(error => showError("Unable to load providers. " + error.message));
