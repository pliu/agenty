import { clearRetry } from "./submissions.js";

export const state = {
  sessions: [],
  selected: "",
  connected: false,
  turn: null,
  sending: new Set(),
  drafts: new Map(),
  providers: new Map(),
};

export function firstTitle(text) {
  return Array.from(text.trim().split(/\s+/).join(" ")).slice(0, 80).join("");
}

export function providerName(id) {
  return state.providers.get(id) ?? id;
}

export function currentSession() {
  return state.sessions.find(item => item.id === state.selected);
}

function forgetSession(id, deleted = false) {
  state.drafts.delete(id);
  state.sending.delete(id);
  // Only a confirmed removal can discard an ambiguous receipt.
  if (deleted) clearRetry(id);
}

export function updateSessions(kind, data) {
  if (kind === "snapshot") {
    const live = new Set(data.map(item => item.id));
    const tracked = new Set([...state.drafts.keys(), ...state.sending]);
    for (const id of tracked) {
      if (id !== "create" && !live.has(id)) forgetSession(id);
    }
    state.sessions = data;
  } else if (kind === "session") {
    const index = state.sessions.findIndex(item => item.id === data.id);
    if (index < 0) state.sessions.unshift(data);
    else state.sessions[index] = data;
  } else if (kind === "removed") {
    state.sessions = state.sessions.filter(item => item.id !== data);
    forgetSession(data, true);
  }
}

const usd = new Intl.NumberFormat("en-US", {
  style: "currency", currency: "USD", minimumFractionDigits: 2, maximumFractionDigits: 4,
});

export function sessionCost(session) {
  const amount = session.estimated_cost_usd;
  if (amount == null) return session.cost_partial ? "Cost unavailable" : "";
  const value = amount > 0 && amount < 0.0001 ? "<$0.0001" : usd.format(amount);
  return "Est. " + value + (session.cost_partial ? " (partial)" : "");
}

export const failures = {
  authentication: "Authentication failed.", billing: "Billing error.", rate_limit: "Rate limit reached.",
  timeout: "The agent timed out.", transport: "Connection lost.", server: "Provider error.",
  process: "The agent process stopped.", request: "The provider rejected the request.",
};

export function terminalNotice({ status, failure }) {
  if (status === "completed") return "_No final answer._";
  if (status === "interrupted" || status === "cancelled") return "_Turn interrupted._";
  return "_Turn failed." + (Object.hasOwn(failures, failure) ? " " + failures[failure] : "") + "_";
}

export function questionAnswers(choices, value) {
  const checked = choices.filter(choice => choice.checked).map(choice => choice.value);
  if (!value) return checked;
  return choices[0]?.type === "checkbox" ? [...checked, value] : [value];
}
