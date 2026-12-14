// A retry recovers the receipt for an outstanding submission. Only an
// explicit new send may start work after a terminal failure.
export const submissions = new Map();

export function submissionFor(id, text) {
  if (!submissions.has(id)) submissions.set(id, new Map());
  const pending = submissions.get(id);
  if (!pending.has(text)) pending.set(text, { key: crypto.randomUUID() });
  return pending.get(text);
}

// Store a digest per unresolved request. Never persist the prompt.
let retryPrefix = "agenty.retry.";
export function setAccount(account) {
  submissions.clear();
  retryPrefix = "agenty.retry." + account + ".";
}
function outstanding(id) {
  const stored = JSON.parse(sessionStorage.getItem(retryPrefix + id));
  // Recover a single outstanding request from older clients too.
  return stored?.digest ? { [stored.digest]: stored.key } : stored || {};
}

export async function retryKey(id, text, chooseNew) {
  const submission = submissionFor(id, text);
  let retry = submission.attempted;
  try {
    const bytes = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
    const digest = Array.from(new Uint8Array(bytes), b => b.toString(16).padStart(2, "0")).join("");
    submission.digest = digest;
    const previous = outstanding(id)[digest];
    if (previous) {
      retry = true;
      submission.key = previous;
    }
  } catch { /* In-memory recovery when storage is disabled. */ }
  if (retry && chooseNew?.()) submission.key = crypto.randomUUID();
  submission.attempted = true;
  try {
    if (submission.digest) sessionStorage.setItem(retryPrefix + id,
      JSON.stringify({ ...outstanding(id), [submission.digest]: submission.key }));
  } catch { /* In-memory only. */ }
  return submission.key;
}

export function clearRetry(id, key) {
  const pending = submissions.get(id);
  if (key && pending) {
    for (const [text, request] of pending) if (request.key === key) pending.delete(text);
  }
  if (!key || !pending?.size) submissions.delete(id);
  try {
    const remaining = key ? Object.fromEntries(Object.entries(outstanding(id)).filter(([, v]) => v !== key)) : {};
    if (Object.keys(remaining).length) sessionStorage.setItem(retryPrefix + id, JSON.stringify(remaining));
    else sessionStorage.removeItem(retryPrefix + id);
  } catch { /* In-memory only. */ }
}

export function pruneRetries(live) {
  const tracked = new Set(submissions.keys());
  try {
    for (const key of Object.keys(sessionStorage)) {
      if (key.startsWith(retryPrefix)) tracked.add(key.slice(retryPrefix.length));
    }
  } catch { /* In-memory only. */ }
  for (const id of tracked) {
    if (id !== "create" && !live.has(id)) clearRetry(id);
  }
}

export async function sendPrompt(id, text, send, chooseNew) {
  const key = await retryKey(id, text, chooseNew);
  try {
    const response = await send(key);
    clearRetry(id, key);
    return response;
  } catch (error) {
    if (error.status === 409 && error.details?.code === "turn_ended") clearRetry(id, key);
    throw error;
  }
}
