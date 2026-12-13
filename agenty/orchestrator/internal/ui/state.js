export const state = {
  sessions: [],
  selected: "",
  connection: null,
  connected: false,
  turn: null,
  submissions: new Map(),
  sending: new Set(),
  drafts: new Map(),
  providers: new Map(),
};

export function providerName(id) {
  return state.providers.get(id) ?? id;
}

export function currentSession() {
  return state.sessions.find(item => item.id === state.selected);
}

export function updateSessions(kind, data) {
  if (kind === "snapshot") {
    state.sessions = data;
  } else if (kind === "session") {
    const index = state.sessions.findIndex(item => item.id === data.id);
    if (index < 0) state.sessions.unshift(data);
    else state.sessions[index] = data;
  } else if (kind === "removed") {
    state.sessions = state.sessions.filter(item => item.id !== data);
    state.submissions.delete(data);
    state.drafts.delete(data);
  }
}

export function submissionFor(id, text) {
  const existing = state.submissions.get(id);
  if (existing?.text === text) return existing;
  const submission = { key: crypto.randomUUID(), text };
  state.submissions.set(id, submission);
  return submission;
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
