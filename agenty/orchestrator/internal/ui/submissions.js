// A retry recovers the receipt for an outstanding submission. Only an
// explicit new send may start work after a terminal failure.
export const submissions = new Map();

export function submissionFor(id, text) {
  const existing = submissions.get(id);
  if (existing?.text === text) return existing;
  const submission = { key: crypto.randomUUID(), text };
  submissions.set(id, submission);
  return submission;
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
  submissions.delete(id);
  try { sessionStorage.removeItem(retryPrefix + id); } catch { /* In-memory only. */ }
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

export async function sendPrompt(id, text, send) {
  const key = await retryKey(id, text);
  try {
    const response = await send(key);
    clearRetry(id);
    return response;
  } catch (error) {
    if (error.status === 409 && error.details?.code === "turn_ended") clearRetry(id);
    throw error;
  }
}
