const element = id => document.getElementById(id);
const names = { claude: "Claude", codex: "Codex" };
const sessionsURL = "/api/sessions";
const markdown = window.markdownit?.({ html: false });
if (markdown) {
  markdown.renderer.rules.link_open = (tokens, index, options, _env, renderer) => {
    tokens[index].attrSet("target", "_blank");
    tokens[index].attrSet("rel", "noopener noreferrer");
    return renderer.renderToken(tokens, index, options);
  };
  // Show image descriptions without fetching URLs embedded in replies.
  markdown.renderer.rules.image = (tokens, index) => markdown.utils.escapeHtml(tokens[index].content);
}
let sessions = [];
let selected = "";
let connection;
let connected = false;
let turn = null;
let refreshing = false;

function node(tag, text, className) {
  const result = document.createElement(tag);
  if (text !== undefined) result.textContent = text;
  if (className) result.className = className;
  return result;
}

function showError(message = "") {
  const box = element("error");
  box.textContent = message;
  box.hidden = !message;
}

async function request(path, options = {}) {
  const response = await fetch(path, {
    cache: "no-store",
    ...options,
    headers: { ...(options.body && { "Content-Type": "application/json" }), ...options.headers },
  });
  if (!response.ok) throw new Error((await response.text()).trim() || response.statusText);
  return response;
}

function sessionURL(id = selected) {
  return sessionsURL + "/" + encodeURIComponent(id);
}

function updateControls() {
  const session = sessions.find(item => item.id === selected);
  element("title").textContent = session ? names[session.provider] + (session.model ? " · " + session.model : "") : "Choose a session";
  element("status").textContent = session ? session.state + (session.reason ? " · " + session.reason : "") : "";
  element("stop").hidden = !session || ["stopping", "stopped"].includes(session.state);
  element("interrupt").hidden = !session || session.state !== "ready" || turn === null;
  element("compose").hidden = !session || session.state !== "ready";
  element("compose").querySelector("button").disabled = !connected || turn !== null;
  element("empty").hidden = Boolean(session);
}

function renderSessions() {
  const list = sessions.map(session => {
    const link = node("a", names[session.provider] + " · " + session.id.slice(0, 8));
    link.href = "#" + session.id;
    if (session.id === selected) link.setAttribute("aria-current", "true");
    link.append(node("small", session.state));
    return link;
  });
  element("sessions").replaceChildren(...list);
  updateControls();
}

async function refreshSessions() {
  if (refreshing) return;
  refreshing = true;
  try {
    sessions = await (await request(sessionsURL)).json();
    renderSessions();
    const session = sessions.find(item => item.id === selected);
    if (session?.state === "ready" && !connection) {
      const controller = new AbortController();
      connection = controller;
      listen(session.id, controller);
    } else if (session?.state !== "ready" && connection) {
      connection.abort();
      connection = undefined;
      connected = false;
      updateControls();
    }
  } catch (error) {
    showError(error.message);
  } finally {
    refreshing = false;
  }
}

function selectSession() {
  const id = location.hash.slice(1);
  if (selected !== id) {
    connection?.abort();
    connection = undefined;
    connected = false;
    selected = id;
    turn = null;
    for (const target of ["messages", "requests"]) element(target).replaceChildren();
    showError();
  }
  renderSessions();
  refreshSessions();
}

function renderMessage(message) {
  let row = document.getElementById("message-" + message.id);
  if (!row) {
    row = node("article", undefined, message.role);
    row.id = "message-" + message.id;
    row.append(
      node("div", message.role === "user" ? "You" : "Agent", "role"),
      message.role === "assistant" ? node("div", undefined, "markdown-body") : node("p"),
    );
    const prompt = message.role === "assistant" && document.getElementById("message-" + message.turn_id + ":user");
    if (prompt) prompt.after(row);
    else element("messages").append(row);
  }
  const content = row.lastElementChild;
  if (message.role === "assistant" && markdown) {
    content.innerHTML = markdown.render(message.text);
  } else {
    content.textContent = message.text;
  }
}

function renderTranscript(messages) {
  for (const message of messages) {
    if (message.role === "user" || (message.status === "completed" && message.text)) renderMessage(message);
  }
}

async function loadCompletedMessage(turnID, controller) {
  try {
    const snapshot = await (await request(sessionURL() + "/messages", { signal: controller.signal })).json();
    if (connection === controller) {
      renderTranscript(snapshot.messages.filter(message => message.turn_id === turnID && message.role === "assistant"));
    }
  } catch (error) {
    if (connection === controller) showError(error.message);
  }
}

function renderRequest(item) {
  if (document.getElementById("request-" + item.id)) return;
  const form = node("form", undefined, "request");
  form.id = "request-" + item.id;
  form.append(node("strong", item.kind === "approval" ? "Approval requested" : "Agent question"));
  const actions = node("div", undefined, "actions");
  if (item.kind === "approval") {
    form.append(node("div", item.tool || "Tool"));
    const details = node("details");
    details.append(node("summary", "Tool input"), node("pre", JSON.stringify(item.input, null, 2)));
    form.append(details);
    for (const [title, allow] of [["Approve", true], ["Deny", false]]) {
      const button = node("button", title);
      button.type = "button";
      button.onclick = () => respond(form, item.id, { allow });
      actions.append(button);
    }
  } else {
    const fields = item.questions.map((question, index) => {
      const field = node("fieldset");
      field.append(node("legend", question.question || question.header || "Question"));
      const choices = [];
      for (const option of question.options || []) {
        const label = node("label");
        const input = node("input");
        input.type = question.multiSelect || question.is_multi_select ? "checkbox" : "radio";
        input.name = "question-" + index;
        input.value = option.label || option.text || option.id;
        label.append(input, document.createTextNode(input.value));
        if (option.description) label.append(node("span", " · " + option.description));
        field.append(label);
        choices.push(input);
      }
      const other = node("input");
      other.type = "text";
      other.placeholder = choices.length ? "Or enter your own answer" : "Your answer";
      other.setAttribute("aria-label", other.placeholder);
      field.append(other);
      form.append(field);
      return { id: question.id, choices, other };
    });
    const button = node("button", "Send answers", "primary");
    actions.append(button);
    form.onsubmit = event => {
      event.preventDefault();
      const answers = {};
      for (const { id, choices, other } of fields) {
        const value = other.value.trim();
        answers[id] = value ? [value] : choices.filter(choice => choice.checked).map(choice => choice.value);
        if (!answers[id].length) return showError("Answer each question first.");
      }
      respond(form, item.id, { answers });
    };
  }
  form.append(actions);
  element("requests").append(form);
}

async function respond(form, id, body) {
  const buttons = form.querySelectorAll("button");
  buttons.forEach(button => button.disabled = true);
  try {
    await request(sessionURL() + "/requests/" + encodeURIComponent(id), {
      method: "POST", body: JSON.stringify(body),
    });
    form.remove();
    showError();
  } catch (error) {
    buttons.forEach(button => button.disabled = false);
    showError(error.message);
  }
}

function acceptEvent(event, data) {
  const id = data.turn_id;
  switch (event) {
    case "turn.started":
      turn = id;
      renderMessage({ id: id + ":user", role: "user", text: data.text });
      break;
    case "turn.completed": {
      if (data.status === "completed") {
        if (data.result) renderMessage({ id: id + ":assistant", turn_id: id, role: "assistant", text: data.result });
        else if (data.result === undefined && connection) loadCompletedMessage(id, connection);
      }
      if (data.status === "failed") showError(data.error?.message || data.error || data.result || "Agent turn failed.");
      if (turn === id) turn = null;
      break;
    }
    case "input.requested":
      renderRequest(data);
      break;
    case "input.resolved":
      document.getElementById("request-" + data.id)?.remove();
      break;
  }
  updateControls();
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
          if (data.length) onEvent(event, id, JSON.parse(data.join("\n")));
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

async function listen(id, controller) {
  const { signal } = controller;
  const base = sessionURL(id);
  let cursor;
  try {
    while (!signal.aborted) {
      try {
        if (cursor === undefined) {
          const snapshot = await (await request(base + "/messages", { signal })).json();
          if (signal.aborted) break;
          for (const target of ["messages", "requests"]) element(target).replaceChildren();
          turn = snapshot.messages.find(item => item.status === "running")?.turn_id ?? null;
          renderTranscript(snapshot.messages);
          for (const item of snapshot.requests) if (item.status === "pending") renderRequest(item);
          cursor = String(snapshot.through_event_id);
        }
        const response = await fetch(base + "/events", { signal, headers: { "Last-Event-ID": cursor } });
        if (response.status === 409) {
          await response.body.cancel();
          cursor = undefined;
        } else if (response.ok) {
          if (signal.aborted) break;
          connected = true;
          updateControls();
          await readEvents(response, signal, (event, eventID, data) => {
            if (!signal.aborted) {
              acceptEvent(event, data);
              if (eventID) cursor = eventID;
            }
          });
        } else {
          await response.body.cancel();
        }
      } catch (error) {
        if (!signal.aborted) showError("Connecting to worker…");
      }
      if (signal.aborted) break;
      connected = false;
      updateControls();
      await new Promise(resolve => setTimeout(resolve, 900));
    }
  } finally {
    if (connection === controller) {
      connection = undefined;
      connected = false;
      updateControls();
    }
  }
}

element("create").onsubmit = async event => {
  event.preventDefault();
  const button = element("create").querySelector("button");
  button.disabled = true;
  try {
    const session = await (await request(sessionsURL, {
      method: "POST",
      headers: { "Idempotency-Key": crypto.randomUUID() },
      body: JSON.stringify({ provider: element("provider").value, model: element("model").value }),
    })).json();
    location.hash = session.id;
  } catch (error) {
    showError(error.message);
  } finally {
    button.disabled = false;
  }
};

element("compose").onsubmit = async event => {
  event.preventDefault();
  const id = selected;
  const prompt = element("prompt");
  const text = prompt.value.trim();
  if (!text) return;
  const button = element("compose").querySelector("button");
  button.disabled = true;
  try {
    await request(sessionURL(id) + "/messages", { method: "POST", body: JSON.stringify({ text }) });
    if (selected === id) {
      prompt.value = "";
      showError();
    }
  } catch (error) {
    if (selected === id) showError(error.message);
  } finally {
    updateControls();
  }
};

for (const [button, suffix, method] of [["stop", "", "DELETE"], ["interrupt", "/interrupt", "POST"]]) {
  element(button).onclick = async () => {
    try {
      await request(sessionURL() + suffix, { method });
      showError();
      refreshSessions();
    } catch (error) {
      showError(error.message);
    }
  };
}

window.addEventListener("hashchange", selectSession);
selectSession();
setInterval(refreshSessions, 1500);
