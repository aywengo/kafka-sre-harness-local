// What a chat notification says, and what the provider's own API says about it.
//
// A chat message is only a pointer to an alert. parseNotification takes the
// pointer out of the text: a fingerprint and a start instant, or a PagerDuty
// incident id. confirmAlert then asks the provider with one read-only GET to the
// base URL in the local config. Labels, service, status, times and the claim all
// come from that answer. A URL in a message is never fetched, a redirect is
// never followed, and every answer that is not a clear yes is unconfirmed.

import { normalizeTimestamp, oneLine, pickLabels, allowedLabelKeys } from "./webhooks.mjs";
import { credentialGuard, WITHHELD } from "./withhold.mjs";

export const MAX_SOURCE_BYTES = 8 * 1024 * 1024;
const SOURCE_TIMEOUT_MS = 15_000;
export const MAX_LINES = 50;

// One alert per line, and nothing else on the line.
const MARKER = "kafka-sre-alert";
const MARKER_LINE = /^kafka-sre-alert (firing|resolved) ([A-Za-z0-9]{8,128}) (\S{20,35})$/;
// The link PagerDuty puts in its own messages. Only the id is used.
const PAGERDUTY_LINK = /https:\/\/(?:[a-z0-9-]{1,63}\.){1,4}pagerduty\.com\/incidents\/([A-Za-z0-9]{1,32})(?![A-Za-z0-9])/g;
const PAGERDUTY_ID = /^(?=[A-Z0-9]*[A-Z])[A-Z0-9]{1,32}$/;
const PAGERDUTY_KIND = new Map([["triggered", "firing"], ["acknowledged", "acknowledged"], ["resolved", "resolved"]]);
const SERVICE_ID = /^[A-Za-z0-9]{1,32}$/;

export function isLoopbackHost(hostname) {
  const host = String(hostname).toLowerCase().replace(/^\[|\]$/g, "");
  return host === "127.0.0.1" || host === "::1" || host === "localhost";
}

// A base URL from the local config: https, or http on this machine.
export function parseBaseUrl(value, label) {
  let url;
  try {
    url = new URL(String(value ?? ""));
  } catch {
    throw new Error(`${label} is not a URL.`);
  }
  if (url.protocol !== "https:" && !(url.protocol === "http:" && isLoopbackHost(url.hostname))) {
    throw new Error(`${label} must be https, or http on loopback.`);
  }
  if (url.username || url.password || url.search || url.hash) {
    throw new Error(`${label} must not hold a user, a password, a query, or a fragment.`);
  }
  return `${url.origin}${url.pathname.replace(/\/+$/, "")}`;
}

// Somebody else's words are not the publisher's. A quoted line starts with ">",
// which Slack sends as "&gt;", and ">>>" quotes the rest of the text.
function withoutQuotes(text) {
  const kept = [];
  for (const line of text.split(/\r\n|[\n\r\u2028\u2029]/)) {
    const quote = /^[\s\u200b-\u200f\u2060\ufeff]*((?:>|&gt;)+)/.exec(line);
    if (!quote) kept.push(line);
    else if (/^(?:>|&gt;){3}/.test(quote[1])) break;
  }
  return kept;
}

function parseMarkerLines(texts) {
  const byFingerprint = new Map();
  const refs = [];
  const lines = texts.flatMap(withoutQuotes).filter((line) => line.trim().startsWith(MARKER));
  if (lines.length > MAX_LINES) return { refs: [], problem: "too-many-alerts" };
  for (const line of lines) {
    const match = MARKER_LINE.exec(line);
    const startsAt = match ? normalizeTimestamp(match[3]) : "";
    if (!startsAt) {
      refs.push({ problem: "malformed-alert-line" });
      continue;
    }
    const known = byFingerprint.get(match[2]);
    if (known) {
      if (known.hint !== match[1] || known.startsAt !== startsAt) known.problem = "conflicting-alert-lines";
      continue;
    }
    const ref = { hint: match[1], lookupId: match[2], startsAt, occurrenceId: `${match[2]}:${startsAt}` };
    byFingerprint.set(match[2], ref);
    refs.push(ref);
  }
  if (refs.length === 0) return { refs, problem: "missing-alert-line" };
  return { refs, problem: "" };
}

function parsePagerDutyLinks(texts) {
  const ids = new Set();
  for (const text of texts) {
    // The API also takes an incident number. A number is not the incident id, so
    // a link with one names no incident here.
    for (const match of withoutQuotes(text).join("\n").matchAll(PAGERDUTY_LINK)) if (PAGERDUTY_ID.test(match[1])) ids.add(match[1]);
  }
  if (ids.size === 0) return { refs: [], problem: "missing-incident-link" };
  if (ids.size > 1) return { refs: [], problem: "several-incidents" };
  const [id] = ids;
  return { refs: [{ hint: "", lookupId: id, startsAt: "", occurrenceId: id }], problem: "" };
}

export function parseNotification(provider, texts) {
  return provider === "pagerduty" ? parsePagerDutyLinks(texts) : parseMarkerLines(texts);
}

export function retryAfterMs(value, fallbackMs = 30_000) {
  const text = typeof value === "string" ? value.trim() : "";
  return /^\d{1,6}$/.test(text) ? Number(text) * 1000 : fallbackMs;
}

// The body as JSON, or a throw once it is over the limit. The text of an error
// from here is never shown: it could echo what the server sent.
export async function readJsonBody(response, maxBytes) {
  const chunks = [];
  let size = 0;
  for await (const chunk of response.body ?? []) {
    size += chunk.length;
    if (size > maxBytes) throw new Error("The answer is too large.");
    chunks.push(chunk);
  }
  return JSON.parse(Buffer.concat(chunks).toString("utf8"));
}

const no = (reason, retry = false, waitMs = 0) => ({ ok: false, reason, retry, waitMs });

async function get(url, headers, missing, { fetchImpl, signal }) {
  let response;
  try {
    const timeout = AbortSignal.timeout(SOURCE_TIMEOUT_MS);
    response = await fetchImpl(url, {
      method: "GET",
      headers,
      redirect: "manual",
      signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
    });
  } catch {
    return no("source-unavailable", true);
  }
  const drop = (answer) => {
    response.body?.cancel?.().catch(() => {});
    return answer;
  };
  if (response.type === "opaqueredirect" || (response.status >= 300 && response.status < 400)) return drop(no("source-redirected"));
  if (response.status === 404) return drop(no(missing));
  // Asking again with the same credential gives the same answer.
  if (response.status === 401 || response.status === 403) return drop(no("source-refused"));
  if (response.status === 429) return drop(no("source-unavailable", true, retryAfterMs(response.headers.get("retry-after"))));
  if (response.status !== 200) return drop(no("source-unavailable", true));
  try {
    return { ok: true, body: await readJsonBody(response, MAX_SOURCE_BYTES) };
  } catch {
    return no("source-unreadable", true);
  }
}

const millisecond = (startsAt) => startsAt.slice(0, -7);

// The message instant and the API instant, both nine digits and UTC. The
// Alertmanager API prints milliseconds and cuts the rest off, so an API value
// with nothing below a millisecond matches by cutting the message value too.
export function sameStart(messageStart, apiStart) {
  if (!messageStart || !apiStart) return false;
  if (apiStart.endsWith("000000Z")) return millisecond(messageStart) === millisecond(apiStart);
  return messageStart === apiStart;
}

// What a report says of the provider's own text. Each field is checked as it came,
// before it is joined, cut or cleaned, and one that may hold a credential is replaced
// as a whole. The clean text is cut to max characters. The sentence does not count.
export function claimText(fields, guard, max) {
  const shown = fields.filter((field) => typeof field === "string" && field.trim() !== "")
    .map((field) => (guard.holds(field) ? WITHHELD : field));
  // A name at the end of one field can have its value in the next one.
  if (guard.holds(shown.join(" "))) return WITHHELD;
  // A link in JSON can have a backslash before each slash.
  const clean = (text, room) => oneLine(text.replace(/https?:(?:\\{1,8}(?:\/|u002f)){2}\S*/gi, "[link removed]"), room);
  if (!shown.includes(WITHHELD)) return clean(shown.join(" "), max);
  let room = max;
  return shown.map((field) => {
    if (field === WITHHELD) return field;
    const text = clean(field, room).trimEnd();
    room = Math.max(0, room - text.length - 1);
    return text;
  }).filter(Boolean).join(" ");
}

// The alert name and the claim stand side by side in a report. Each one is clean by
// itself. When they are not clean together, neither of them is shown.
function together(alertname, claim, guard) {
  if (!alertname || !claim || !guard.holds(`${alertname} ${claim}`)) return { alertname, claim };
  return { alertname: WITHHELD, claim: WITHHELD };
}

async function confirmGroupAlert(integration, source, ref, token, options) {
  const route = integration.provider === "grafana" ? "/api/alertmanager/grafana/api/v2/alerts" : "/api/v2/alerts";
  const headers = { accept: "application/json" };
  if (token) headers.authorization = `Bearer ${token}`;
  // The list itself is missing: the base URL is wrong, and that says nothing about
  // the alert.
  const answer = await get(`${source.baseUrl}${route}`, headers, "source-not-found", options);
  if (!answer.ok) return answer;
  if (!Array.isArray(answer.body)) return no("source-unreadable", true);
  const named = answer.body.filter((row) => row && typeof row === "object" && row.fingerprint === ref.lookupId)
    .map((row) => ({ row, startsAt: normalizeTimestamp(row.startsAt) }));
  if (named.some((item) => !item.startsAt)) return no("source-unreadable", true);
  // Count everything in that millisecond first, whatever its state. The digits
  // below it cannot choose between two alerts, only accept or refuse the one.
  const near = named.filter((item) => millisecond(item.startsAt) === millisecond(ref.startsAt));
  if (near.length > 1) return no("ambiguous-at-source");
  // Alertmanager leaves a resolved alert out of this list. It also leaves out
  // one it lost in a restart, so absence says nothing about recovery.
  if (near.length === 0 || !sameStart(ref.startsAt, near[0].startsAt)) return no("not-at-source");
  const [{ row }] = near;
  if (row.status?.state === "suppressed") return no("suppressed-at-source");
  if (row.status?.state !== "active") return no("not-active-at-source");
  // The labels are compared with the local rules and go nowhere else. The alert name
  // is the only one that is shown.
  const labels = pickLabels(row.labels, allowedLabelKeys(integration));
  // A long one is dropped, and one with a credential in it is withheld first.
  const given = row.labels?.alertname;
  const alertname = typeof given === "string" && options.guard.holds(given) ? given : labels.alertname;
  const annotations = row.annotations && typeof row.annotations === "object" ? row.annotations : {};
  return {
    ok: true,
    alert: {
      kind: "firing",
      occurrenceId: ref.occurrenceId,
      lookupId: ref.lookupId,
      labels,
      ...together(claimText([alertname], options.guard, 80), claimText([annotations.summary, annotations.description], options.guard, 240), options.guard),
      serviceId: "",
    },
  };
}

async function confirmIncident(source, ref, token, options) {
  const headers = {
    accept: "application/vnd.pagerduty+json;version=2",
    authorization: `Token token=${token}`,
  };
  const answer = await get(`${source.baseUrl}/incidents/${ref.lookupId}`, headers, "not-at-source", options);
  if (!answer.ok) return answer;
  const incident = answer.body?.incident;
  if (!incident || typeof incident !== "object") return no("source-unreadable", true);
  if (incident.id !== ref.lookupId) return no("not-at-source");
  const kind = PAGERDUTY_KIND.get(incident.status);
  const occurredAt = normalizeTimestamp(incident.last_status_change_at) || normalizeTimestamp(incident.created_at);
  const serviceId = incident.service?.id;
  if (!kind || !occurredAt || typeof serviceId !== "string" || !SERVICE_ID.test(serviceId)) return no("source-unreadable", true);
  return {
    ok: true,
    alert: {
      kind,
      occurrenceId: incident.id,
      lookupId: incident.id,
      occurredAt,
      labels: Object.create(null),
      alertname: "",
      claim: claimText([incident.title], options.guard, 240),
      serviceId,
    },
  };
}

// source is { baseUrl, tokenEnv } from the local config, or undefined. guard says
// which text may hold a credential.
export async function confirmAlert(integration, source, ref, { env, fetchImpl, signal, guard } = {}) {
  if (!source) return no("source-not-configured");
  const token = source.tokenEnv ? env?.[source.tokenEnv] ?? "" : "";
  if (source.tokenEnv && !token) return no("source-not-configured");
  const options = { fetchImpl, signal, guard: guard ?? credentialGuard([token]) };
  return integration.provider === "pagerduty"
    ? confirmIncident(source, ref, token, options)
    : confirmGroupAlert(integration, source, ref, token, options);
}
