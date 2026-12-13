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

function post(url, data, key) {
  return request(url, {
    method: "POST",
    headers: key ? { "Idempotency-Key": key } : {},
    body: JSON.stringify(data),
  });
}

export async function providers() {
  return (await request("/api/providers")).json();
}

export async function create(options) {
  return (await post(sessionsURL, options, crypto.randomUUID())).json();
}

export function submit(id, text, key) {
  return post(sessionURL(id) + (key ? "/runs" : "/messages"), { text }, key);
}

export function answer(id, requestID, response) {
  return post(sessionURL(id) + "/requests/" + encodeURIComponent(requestID), response);
}

export function rename(id, title, onlyIfEmpty = false) {
  return request(sessionURL(id), {
    method: "PATCH", body: JSON.stringify({ title, only_if_empty: onlyIfEmpty }),
  });
}

export function action(id, command) {
  return post(sessionURL(id) + "/" + command);
}
