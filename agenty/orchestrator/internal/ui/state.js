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

export function firstTitle(text) {
  return Array.from(text.trim().split(/\s+/).join(" ")).slice(0, 80).join("");
}

export function providerName(id) {
  return state.providers.get(id) ?? id;
}

export function currentSession() {
  return state.sessions.find(item => item.id === state.selected);
}

function forgetSession(id) {
  state.drafts.delete(id);
  state.sending.delete(id);
  clearRetry(id);
}

export function updateSessions(kind, data) {
  if (kind === "snapshot") {
    const live = new Set(data.map(item => item.id));
    const tracked = new Set([...state.drafts.keys(), ...state.submissions.keys(), ...state.sending]);
    try {
      for (const key of Object.keys(sessionStorage)) {
        if (key.startsWith(retryPrefix)) tracked.add(key.slice(retryPrefix.length));
      }
    } catch { /* In-memory only. */ }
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
    forgetSession(data);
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

// Retain only a digest and an opaque key across a tab reload. The prompt
// itself stays in memory. Browsers with storage disabled still retry in-tab.
const retryPrefix = "agenty.retry.";
export async function retryKey(id, text) {
  const submission = submissionFor(id, text);
  try {
    const bytes = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
    const digest = Array.from(new Uint8Array(bytes), b => b.toString(16).padStart(2, "0")).join("");
    const previous = JSON.parse(sessionStorage.getItem(retryPrefix + id));
    if (previous?.digest === digest) submission.key = previous.key;
    sessionStorage.setItem(retryPrefix + id, JSON.stringify({ digest, key: submission.key }));
  } catch { /* Storage may be unavailable. */ }
  return submission.key;
}

export function clearRetry(id) {
  state.submissions.delete(id);
  try { sessionStorage.removeItem(retryPrefix + id); } catch { /* In-memory only. */ }
}

const failures = {
  authentication: "Authentication failed.", billing: "Billing error.", rate_limit: "Rate limit reached.",
  timeout: "The agent timed out.", transport: "Connection lost.", server: "Provider error.",
  process: "The agent process stopped.", request: "The provider rejected the request.",
};

export function terminalNotice({ status, failure }) {
  if (status === "completed") return "_No final answer._";
  if (status === "interrupted" || status === "cancelled") return "_Turn interrupted._";
  return "_Turn failed." + (Object.hasOwn(failures, failure) ? " " + failures[failure] : "") + "_";
}
