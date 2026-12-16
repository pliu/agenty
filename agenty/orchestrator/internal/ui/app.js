import * as api from "./api.js";
import { setAccount } from "./submissions.js";
import { conversation, watchSessions } from "./streams.js";
import { state, currentSession, providerName, updateSessions } from "./state.js";
import {
  clearTranscript, element, renderMessage, renderProfiles, renderProviders, renderRequest,
  renderSessions, renderTranscript, showError, updateControls,
} from "./render.js";

const stream = conversation({
  onSnapshot(snapshot) {
    showError("", "history");
    clearTranscript();
    state.turn = snapshot.messages.find(item => item.status === "running")?.turn_id ?? null;
    renderTranscript(snapshot.messages);
    for (const item of snapshot.requests) if (item.status === "pending") renderRequest(item, respond);
  },
  onEvent: acceptEvent,
  onClose() {
    state.turn = null;
    showError("", "stream");
    showError("", "history");
    element("requests").replaceChildren();
  },
  onConnection(online) {
    state.connected = online;
    if (online) showError("", "stream");
    updateControls();
  },
  onError(error, live) {
    if (live) showError("Connecting to worker…", "stream");
    else showError("Could not load history. " + error.message, "history");
  },
});

element("retry-history").onclick = () => {
  stream.close();
  syncSelection();
};

function syncSelection() {
  renderSessions();
  const session = currentSession();
  if (!session && !state.drafts.has(state.selected)) element("prompt").value = "";
  if (!session) clearTranscript();
  stream.select(session);
}

function selectSession() {
  const id = location.hash.slice(1);
  if (state.selected !== id) {
    stream.close();
    state.selected = id;
    element("prompt").value = state.drafts.get(id) || "";
    state.turn = null;
    clearTranscript();
    showError();
  }
  syncSelection();
}

function chooseNew() {
  return window.confirm("An identical request has no confirmed receipt. OK sends a new request and may repeat the work. Cancel retries the original safely.");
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
      renderTranscript([{ id: id + ":assistant", turn_id: id, role: "assistant",
        status: data.status, text: data.result, failure: data.failure }]);
      if (state.turn === id) state.turn = null;
      break;
    }
    case "agent.error":
      showError(data.message || "Provider error");
      break;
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
  if (event.currentTarget.querySelector("button").disabled) return;
  state.creating = true;
  updateControls();
  try {
    const session = await api.create({
      profile: element("profile").value, provider: element("provider").value, model: element("model").value,
    }, chooseNew);
    if (!state.sessions.some(item => item.id === session.id)) updateSessions("session", session);
    location.hash = session.id;
  } catch (error) {
    showError(error.message);
  } finally {
    state.creating = false;
    updateControls();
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
    await api.submit(session, text, chooseNew);
    if (state.drafts.get(id)?.trim() === text) state.drafts.delete(id);
    if (state.selected === id && prompt.value.trim() === text) {
      prompt.value = "";
      showError();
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
    if (state.selected === session.id) showError();
  } catch (error) {
    if (state.selected === session.id) showError(error.message);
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

async function signIn() {
  let user;
  try {
    user = await api.me();
  } catch (error) {
    element("login-status").textContent = error.status === 401
      ? "Sign in to start an agent or return to your sessions."
      : "Could not check your account. Reload to try again.";
    element("sign-in").hidden = error.status !== 401;
    return;
  }
  setAccount(user.account);
  element("login").hidden = true;
  element("sidebar").hidden = element("workspace").hidden = false;
  element("user").textContent = user.name;
  element("logout").onclick = async () => {
    try {
      await api.logout();
      location.replace("/agenty/");
    } catch (error) {
      showError(error.message);
    }
  };

  async function checkAccount() {
    try {
      if ((await api.me()).account !== user.account) location.reload();
    } catch (error) {
      if (error.status === 401) location.replace("/agenty/");
    }
  }
  window.addEventListener("pageshow", event => { if (event.persisted) location.reload(); });
  window.addEventListener("focus", checkAccount);
  renderProfiles(user.profiles);
  window.addEventListener("hashchange", selectSession);
  selectSession();
  watchSessions((kind, data) => {
    if (kind === "profiles") return renderProfiles(data);
    updateSessions(kind, data);
    syncSelection();
  }, online => {
    element("connection-status").hidden = online;
    if (!online) checkAccount();
  });
  loadProviders();
}

async function loadProviders(delay = 1000) {
  try {
    const providers = await api.providers();
    state.providers = new Map(providers.map(({ id, name }) => [id, name]));
    showError("", "providers");
    renderProviders();
  } catch (error) {
    showError("Unable to load providers. " + error.message, "providers");
    setTimeout(() => loadProviders(Math.min(15000, delay * 2)), delay);
  }
}
signIn();
