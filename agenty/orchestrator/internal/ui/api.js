import { sendWithReceipt } from "./submissions.js";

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
  return sendWithReceipt("create", JSON.stringify(options),
    async key => (await post(sessionsURL, options, key)).json(), chooseNew);
}

export async function submit(session, text, chooseNew) {
  return sendWithReceipt(session.id, text, async key => {
    const response = await post(sessionURL(session.id) + "/messages", { text }, key, session.run?.id);
    const receipt = await response.json().catch(() => null);
    if (response.status !== 202 || !Number.isSafeInteger(receipt?.turn_id) || receipt.turn_id <= 0) {
      throw new Error("Delivery unconfirmed. Retry this message to check its receipt.");
    }
    return receipt;
  }, chooseNew);
}

export function answer(id, requestID, response) {
  return post(sessionURL(id) + "/requests/" + encodeURIComponent(requestID), response);
}

export function rename(id, title) {
  return request(sessionURL(id), {
    method: "PATCH", body: JSON.stringify({ title }),
  });
}

export function action(id, command, target) {
  return post(sessionURL(id) + "/" + command, target);
}
