import { state, currentSession, providerName, sessionCost, terminalNotice, questionAnswers } from "./state.js";

export const element = id => document.getElementById(id);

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

function node(tag, text, className) {
  const result = document.createElement(tag);
  if (text !== undefined) result.textContent = text;
  if (className) result.className = className;
  return result;
}

const errors = new Map();

export function showError(message = "", source = "action") {
  if (message) errors.set(source, message);
  else errors.delete(source);
  const box = element("error");
  box.textContent = [...errors.values()].join(" ");
  box.hidden = !errors.size;
  element("retry-history").hidden = !errors.has("history");
}

export function renderProfiles(profiles) {
  state.profiles = profiles;
  const picker = element("profile");
  const selected = picker.value;
  picker.replaceChildren(...(profiles ?? []).map(p => new Option(p.name, p.id)));
  if (profiles?.some(p => p.id === selected)) picker.value = selected;
  const status = element("profile-status");
  status.hidden = Boolean(profiles?.length);
  status.textContent = profiles == null
    ? "Agent profiles are temporarily unavailable. Retrying…"
    : "Your account has no agent profiles. Contact your administrator.";
  updateControls();
}

export function updateControls() {
  element("create").hidden = !state.profiles?.length;
  element("create").querySelector("button").disabled = state.creating || !state.providers.size || !state.profiles?.length;
  const session = currentSession();
  const restartable = ["stopped", "failed"].includes(session?.state);
  element("title").textContent = session ? session.title || providerName(session.provider) : "Choose a session";
  const provider = session?.title ? providerName(session.provider) : "";
  const policy = { ask: "Ask for approval", bypass: "Bypass permissions" }[session?.policy];
  element("status").textContent = session
    ? [session.profile, provider, session.model, "Interactive", policy, session.state, sessionCost(session), session.reason].filter(Boolean).join(" · ")
    : "";
  element("start").hidden = !restartable;
  element("stop").hidden = !session || ["stopping", "stopped", "deleting"].includes(session.state);
  element("delete").hidden = !session || session.state === "deleting";
  element("rename").hidden = !session || session.state === "deleting";
  element("interrupt").hidden = !session || session.state !== "ready" || state.turn === null;
  element("compose").hidden = session?.state !== "ready";
  element("compose").querySelector("button").disabled = state.sending.has(state.selected) || !state.connected || state.turn !== null;
  element("empty").hidden = Boolean(session) || !state.profiles?.length;
}

export function renderSessions() {
  const list = state.sessions.map(session => {
    const link = node("a", session.title || providerName(session.provider) + " · " + session.id.slice(0, 8));
    link.href = "#" + session.id;
    if (session.id === state.selected) link.setAttribute("aria-current", "true");
    link.append(node("small", [providerName(session.provider), session.state].join(" · ")));
    const cost = sessionCost(session);
    if (cost) link.append(node("small", cost));
    return link;
  });
  element("sessions").replaceChildren(...list);
  updateControls();
}

export function renderMessage(message) {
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

export function renderTranscript(messages) {
  for (const message of messages) {
    if (message.role === "user" || (message.status === "completed" && message.text)) {
      renderMessage(message);
    } else if (message.status && message.status !== "running") {
      renderMessage({ ...message, text: terminalNotice(message) });
    }
  }
}

export function renderRequest(item, respond) {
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
        answers[id] = questionAnswers(choices, value);
        if (!answers[id].length) return showError("Answer each question first.");
      }
      respond(form, item.id, { answers });
    };
  }
  form.append(actions);
  element("requests").append(form);
}


export function clearTranscript() {
  for (const target of ["messages", "requests"]) element(target).replaceChildren();
}

export function renderProviders() {
  const options = Array.from(state.providers, ([id, name]) => new Option(name, id));
  element("provider").replaceChildren(...options);
  renderSessions();
}
