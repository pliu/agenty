import { retryKey, clearRetry } from "./state.js";

export const sessionsURL = "/api/sessions";

export async function request(path, options = {}) {
  const response = await fetch(path, {
    cache: "no-store",
    ...options,
    headers: { ...(options.body && { "Content-Type": "application/json" }), ...options.headers },
  });
  if (!response.ok) throw new Error((await response.text()).trim() || response.statusText);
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

export async function providers() {
  return (await request("/api/providers")).json();
}

export async function create({ provider, model }) {
  const options = { provider, model, mode: "interactive", policy: "ask" };
  const key = await retryKey("create", JSON.stringify(options));
  const session = await (await post(sessionsURL, options, key)).json();
  clearRetry("create");
  return session;
}

export async function submit(session, text) {
  const oneShot = session.mode === "one-shot";
  const key = await retryKey(session.id, text);
  const response = await post(sessionURL(session.id) + (oneShot ? "/runs" : "/messages"),
    { text }, key, oneShot ? undefined : session.run?.id);
  clearRetry(session.id);
  return response;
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
