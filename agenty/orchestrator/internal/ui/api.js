import { retryKey, clearRetry, sendPrompt } from "./submissions.js";

export const sessionsURL = "/api/sessions";

export async function request(path, options = {}) {
  const response = await fetch(path, {
    cache: "no-store",
    ...options,
    headers: { ...(options.body && { "Content-Type": "application/json" }), ...options.headers },
  });
  if (!response.ok) {
    if (response.status === 401 && path !== "/api/me") location.replace("/agenty/");
    const message = (await response.text()).trim();
    let details;
    if (response.headers.get("content-type")?.includes("application/json")) {
      try { details = JSON.parse(message); } catch { /* Incomplete response, keep the retry key. */ }
    }
    throw Object.assign(new Error(details?.message || message || response.statusText),
      { status: response.status, details });
  }
  return response;
}

export function sessionURL(id) {
  return sessionsURL + "/" + encodeURIComponent(id);
}

export async function snapshot(id, signal) {
  return (await request(sessionURL(id) + "/messages", { signal })).json();
}

function post(url, data, key, runID) {
  return request(url, {
    method: "POST",
    headers: { ...(key && { "Idempotency-Key": key }), ...(runID && { "Agenty-Run-ID": runID }) },
    body: JSON.stringify(data),
  });
}

export async function me() {
  return (await request("/api/me")).json();
}

export function logout() {
  return post("/agenty/auth/logout");
}

export async function providers() {
  return (await request("/api/providers")).json();
}

export async function create({ profile, provider, model }, chooseNew) {
  const options = { profile, provider, model };
  const key = await retryKey("create", JSON.stringify(options), chooseNew);
  const session = await (await post(sessionsURL, options, key)).json();
  clearRetry("create", key);
  return session;
}

export async function submit(session, text, chooseNew) {
  const oneShot = session.mode === "one-shot";
  return sendPrompt(session.id, text, key => post(
    sessionURL(session.id) + (oneShot ? "/runs" : "/messages"),
    { text }, key, oneShot ? undefined : session.run?.id), chooseNew);
}

export function answer(id, requestID, response) {
  return post(sessionURL(id) + "/requests/" + encodeURIComponent(requestID), response);
}

export function rename(id, title, onlyIfEmpty = false) {
  return request(sessionURL(id), {
    method: "PATCH", body: JSON.stringify({ title, only_if_empty: onlyIfEmpty }),
  });
}

export function action(id, command, target) {
  return post(sessionURL(id) + "/" + command, target);
}
