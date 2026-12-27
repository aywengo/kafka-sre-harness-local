// Opt-in intake for Grafana Alerting, PagerDuty Webhooks V3, and Prometheus
// Alertmanager. The receiver does not listen unless a config file sets
// enabled to true. A delivery is authenticated, then mapped by local rules
// to one cluster and namespace. Only a firing occurrence is triaged, and
// only through the existing read-only path. The raw body is never written
// as an incident file, never logged, and never asked to choose a command,
// a credential, a model, or a delivery target. Provider status is recorded
// beside the report. It is not a verified recovery, and a resolved
// occurrence is not opened again.

import { createHmac, createHash, randomBytes, timingSafeEqual } from "node:crypto";
import { mkdir, readFile, rename, stat, unlink, writeFile } from "node:fs/promises";
import http from "node:http";
import https from "node:https";
import path from "node:path";
import { resolveCluster } from "./clusters.mjs";
import { canonicalPath } from "./link-path.mjs";
import { acquireFileLock, withStateLock } from "./lock.mjs";
import { renderReport } from "./report.mjs";
import { scrubText } from "./scrub.mjs";
import { triage } from "./triage.mjs";
import { credentialGuard, WITHHELD } from "./withhold.mjs";

export const LAG_UNVERIFIED = "Consumer lag is unverified: offsets were not read. Healthy pods do not confirm the lag the alert claims.";
export const DEFAULT_MAX_BODY = 256 * 1024;
export const MAX_ALERTS = 50;
const DASHBOARD_PORT = 4173;
// A triage of one occurrence holds that occurrence's own lock while kubectl
// runs, so a second process waits this long for the report before it gives up.
const TRIAGE_WAIT_MS = 5 * 60_000;
const ID_PATTERN = /^[a-z0-9][a-z0-9-]{0,63}$/;
const ENV_PATTERN = /^[A-Z][A-Z0-9_]{0,63}$/;
const LABEL_KEY = /^[A-Za-z][A-Za-z0-9_.-]{0,63}$/;
const SERVICE_ID = /^[A-Za-z0-9]{1,32}$/;
const FINGERPRINT = /^[A-Za-z0-9]{8,128}$/;
const PD_EVENT_ID = /^[A-Za-z0-9]{1,64}$/;
const TIMESTAMP = /^[0-9]{10}$/;
const PROVIDERS = new Set(["grafana", "pagerduty", "alertmanager"]);
// A plain object would treat __proto__, constructor, and toString as kinds.
const PD_KIND = Object.create(null);
PD_KIND["incident.triggered"] = "firing";
PD_KIND["incident.acknowledged"] = "acknowledged";
PD_KIND["incident.unacknowledged"] = "unacknowledged";
PD_KIND["incident.resolved"] = "resolved";

const OFF_MISSING = "Webhook receiver is off. No webhook config file was found. Copy config/webhooks.example.json and set enabled to true.\n";
const OFF_DISABLED = "Webhook receiver is off. Set enabled to true in the webhook config to listen.\n";

function fail(status, reason) {
  const error = new Error(reason);
  error.status = status;
  error.reason = reason;
  return error;
}

function hmacHex(secret, material) {
  return createHmac("sha256", secret).update(material).digest("hex");
}

function sameHex(expected, presented) {
  if (typeof expected !== "string" || typeof presented !== "string") return false;
  const left = Buffer.from(expected.toLowerCase());
  const right = Buffer.from(presented.toLowerCase());
  if (left.length === 0 || left.length !== right.length) return false;
  return timingSafeEqual(left, right);
}

function headerValue(headers, name) {
  if (!headers) return "";
  const want = String(name).toLowerCase();
  for (const [key, raw] of Object.entries(headers)) {
    if (String(key).toLowerCase() !== want) continue;
    const value = Array.isArray(raw) ? raw[0] : raw;
    return typeof value === "string" ? value.trim() : "";
  }
  return "";
}

// Outside text as one line without secrets and links. The scrubber comes first: a
// link that is taken out can hold the closing quote of a value, and the rest of
// that value would stay. A value that is a link can end in the middle of the link
// for the scrubber, so when there are links the rest of that word goes as well.
export function oneLine(value, max = 240) {
  if (typeof value !== "string") return "";
  let text = scrubText(value);
  // A link in JSON can have a backslash, or the letters u002f, before each slash.
  if (/https?:\/\//i.test(value) || /https?:(?:\\{1,8}(?:\/|u002f)){2}/i.test(value)) {
    text = text.replace(/https?:\/\/\S+|https?:(?:\\{1,8}(?:\/|u002f)){2}\S+|\[redacted\]\S+/gi, (word) => (word.startsWith("[") ? "[redacted]" : "[link removed]"));
  }
  return text.replace(/\s+/g, " ").trim().slice(0, max);
}

export function allowedLabelKeys(integration) {
  const keys = new Set(["alertname"]);
  for (const rule of integration.rules) {
    for (const key of Object.keys(rule.labels ?? {})) keys.add(key);
  }
  return keys;
}

export function pickLabels(raw, allowed) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return {};
  const out = Object.create(null);
  for (const key of Object.keys(raw)) {
    if (!allowed.has(key) || !LABEL_KEY.test(key)) continue;
    const value = raw[key];
    if (typeof value !== "string" || value.length === 0 || value.length > 256) continue;
    out[key] = value;
  }
  return out;
}

// Each annotation is checked as it came, before the two are joined or cut. A
// field that may hold a credential is replaced as a whole. A clean one stays.
function shownField(value, guard) {
  if (typeof value !== "string" || value.trim() === "") return "";
  return guard.holds(value) ? WITHHELD : value;
}

function joinFields(parts, max) {
  const kept = parts.filter(Boolean);
  if (kept.length === 0) return "";
  if (!kept.includes(WITHHELD)) return oneLine(kept.join(" "), max);
  let room = max;
  const out = [];
  for (const part of kept) {
    if (part === WITHHELD) {
      out.push(WITHHELD);
      room = Math.max(0, room - WITHHELD.length - 1);
      continue;
    }
    const text = oneLine(part, Math.max(room, 0));
    if (!text) continue;
    out.push(text);
    room = Math.max(0, room - text.length - 1);
  }
  return out.join(" ");
}

export function annotationText(raw, guard = credentialGuard()) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return "";
  const summary = shownField(raw.summary, guard);
  const description = shownField(raw.description, guard);
  // Each field is clean on its own. A name at the end of one and its value in
  // the next is withheld as a whole, before either field is cut.
  if (summary && description && summary !== WITHHELD && description !== WITHHELD && guard.holds(`${summary} ${description}`)) return WITHHELD;
  return joinFields([summary, description], 240);
}

export function signGrafana(secret, timestamp, body) {
  const material = Buffer.concat([Buffer.from(`${timestamp}:`), Buffer.from(body)]);
  return hmacHex(secret, material);
}

export function signPagerDuty(secret, body) {
  return hmacHex(secret, body);
}

function verifyGrafana(integration, headers, body, env, now) {
  const secret = envValue(env, integration.secretEnv);
  if (!secret) throw fail(401, "unauthorized");
  const signature = headerValue(headers, integration.signatureHeader);
  const timestamp = headerValue(headers, integration.timestampHeader);
  if (!signature || !timestamp) throw fail(401, "unauthorized");
  if (!TIMESTAMP.test(timestamp)) throw fail(401, "unauthorized");
  const skew = Math.abs(Math.floor(now.getTime() / 1000) - Number(timestamp));
  if (skew > integration.maxSkewSeconds) throw fail(401, "stale-timestamp");
  const expected = signGrafana(secret, timestamp, body);
  if (!sameHex(expected, signature)) throw fail(401, "unauthorized");
}

function verifyPagerDuty(integration, headers, body, env) {
  const secret = envValue(env, integration.secretEnv);
  if (!secret) throw fail(401, "unauthorized");
  const header = headerValue(headers, "x-pagerduty-signature");
  if (!header) throw fail(401, "unauthorized");
  const expected = signPagerDuty(secret, body);
  let matched = false;
  for (const part of header.split(",")) {
    const piece = part.trim();
    if (!piece.startsWith("v1=")) continue;
    const presented = piece.slice(3);
    if (!/^[0-9a-fA-F]{64}$/.test(presented)) continue;
    if (sameHex(expected, presented)) matched = true;
  }
  if (!matched) throw fail(401, "unauthorized");
}

function verifyAlertmanager(integration, headers, encrypted, env) {
  if (!encrypted) throw fail(401, "not-https");
  const secret = envValue(env, integration.secretEnv);
  if (!secret) throw fail(401, "unauthorized");
  const header = headerValue(headers, "authorization");
  const match = /^Bearer ([A-Za-z0-9._~+/-]{1,256})$/.exec(header);
  if (!match) throw fail(401, "unauthorized");
  const left = Buffer.from(match[1]);
  const right = Buffer.from(secret);
  if (left.length !== right.length || !timingSafeEqual(left, right)) throw fail(401, "unauthorized");
}

function envValue(env, name) {
  const value = env?.[name];
  return typeof value === "string" ? value : "";
}

function configuredSecrets(runtime) {
  const found = [];
  for (const integration of runtime.config?.integrations ?? []) {
    const value = envValue(runtime.env, integration.secretEnv).trim();
    if (value.length >= 8 && value !== "[redacted]") found.push(value);
  }
  return found;
}

function redactConfigured(text, secrets) {
  const list = [...new Set(secrets)].filter((value) => value.length >= 8).sort((a, b) => b.length - a.length);
  let out = String(text ?? "");
  for (const secret of list) {
    if (out.includes(secret)) out = out.split(secret).join("[redacted]");
  }
  return out;
}

function requireObject(value, label) {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new Error(`Webhook config ${label} must be an object.`);
  }
}

function parseRule(rule, provider, index) {
  requireObject(rule, `rules[${index}]`);
  if (!ID_PATTERN.test(String(rule.cluster ?? "")) || !ID_PATTERN.test(String(rule.namespace ?? ""))) {
    throw new Error(`Webhook config rules[${index}] needs a cluster and a namespace.`);
  }
  if (provider === "pagerduty") {
    if (!Array.isArray(rule.serviceIds) || rule.serviceIds.length === 0 || rule.serviceIds.length > 20) {
      throw new Error(`Webhook config rules[${index}] needs serviceIds.`);
    }
    for (const id of rule.serviceIds) {
      if (typeof id !== "string" || !SERVICE_ID.test(id)) throw new Error(`Webhook config rules[${index}] has a service id that was refused.`);
    }
    return { serviceIds: [...rule.serviceIds], cluster: rule.cluster, namespace: rule.namespace };
  }
  const labels = rule.labels ?? {};
  requireObject(labels, `rules[${index}].labels`);
  const picked = Object.create(null);
  const keys = Object.keys(labels);
  if (keys.length > 12) throw new Error(`Webhook config rules[${index}] has too many labels.`);
  for (const key of keys) {
    if (!LABEL_KEY.test(key)) throw new Error(`Webhook config rules[${index}] has a label key that was refused.`);
    const value = labels[key];
    if (typeof value !== "string" || value.length === 0 || value.length > 128) {
      throw new Error(`Webhook config rules[${index}] has a label value that was refused.`);
    }
    picked[key] = value;
  }
  return { labels: picked, cluster: rule.cluster, namespace: rule.namespace };
}

function parseIntegration(entry, index) {
  requireObject(entry, `integrations[${index}]`);
  if (!ID_PATTERN.test(String(entry.id ?? ""))) throw new Error(`Webhook config integrations[${index}] has an id that was refused.`);
  if (!PROVIDERS.has(entry.provider)) throw new Error(`Webhook config integrations[${index}] has a provider that was refused.`);
  if (entry.webhook !== undefined && entry.webhook !== true && entry.webhook !== false) {
    throw new Error(`Webhook config integrations[${index}] webhook must be true or false.`);
  }
  // webhook false is an identity and its rules for chat intake only. The
  // receiver has no route for it, so it needs no signing secret.
  const received = entry.webhook !== false;
  if (received && !ENV_PATTERN.test(String(entry.secretEnv ?? ""))) throw new Error(`Webhook config integrations[${index}] needs secretEnv.`);
  if (!Array.isArray(entry.rules) || entry.rules.length === 0 || entry.rules.length > 20) {
    throw new Error(`Webhook config integrations[${index}] needs rules.`);
  }
  const integration = {
    id: entry.id,
    provider: entry.provider,
    ...(received ? { secretEnv: entry.secretEnv } : { webhook: false }),
    rules: entry.rules.map((rule, ruleIndex) => parseRule(rule, entry.provider, ruleIndex)),
  };
  if (entry.provider === "grafana") {
    integration.signatureHeader = typeof entry.signatureHeader === "string" && entry.signatureHeader.trim()
      ? entry.signatureHeader.trim()
      : "X-Grafana-Alerting-Signature";
    integration.timestampHeader = typeof entry.timestampHeader === "string" && entry.timestampHeader.trim()
      ? entry.timestampHeader.trim()
      : "X-Grafana-Alerting-Signature-Timestamp";
    if (integration.signatureHeader.length > 80 || integration.timestampHeader.length > 80) {
      throw new Error(`Webhook config integrations[${index}] has a header name that was refused.`);
    }
    const skew = entry.maxSkewSeconds === undefined ? 300 : entry.maxSkewSeconds;
    if (!Number.isInteger(skew) || skew < 30 || skew > 3600) {
      throw new Error(`Webhook config integrations[${index}] maxSkewSeconds must be 30 to 3600.`);
    }
    integration.maxSkewSeconds = skew;
  }
  return integration;
}

export function parseWebhookConfig(raw) {
  requireObject(raw, "");
  const enabled = raw.enabled === true;
  if (raw.enabled !== undefined && raw.enabled !== true && raw.enabled !== false) {
    throw new Error("Webhook config enabled must be true or false.");
  }
  const host = raw.host === undefined ? "127.0.0.1" : String(raw.host);
  if (host !== "127.0.0.1" && host !== "::1") {
    throw new Error("Webhook config host must be 127.0.0.1 or ::1.");
  }
  const port = raw.port === undefined ? 8788 : raw.port;
  if (!Number.isInteger(port) || port < 0 || port > 65535 || port === DASHBOARD_PORT) {
    throw new Error("Webhook config port must be a free port. 4173 is the dashboard and is refused.");
  }
  const maxBodyBytes = raw.maxBodyBytes === undefined ? DEFAULT_MAX_BODY : raw.maxBodyBytes;
  if (!Number.isInteger(maxBodyBytes) || maxBodyBytes < 1024 || maxBodyBytes > 1024 * 1024) {
    throw new Error("Webhook config maxBodyBytes must be 1024 to 1048576.");
  }
  const tls = raw.tls ?? {};
  requireObject(tls, "tls");
  const certFile = tls.certFile === undefined || tls.certFile === "" ? "" : String(tls.certFile);
  const keyFile = tls.keyFile === undefined || tls.keyFile === "" ? "" : String(tls.keyFile);
  if ((certFile === "") !== (keyFile === "")) throw new Error("Webhook config tls needs both certFile and keyFile, or neither.");
  if (!Array.isArray(raw.integrations)) throw new Error("Webhook config integrations must be a list.");
  const integrations = raw.integrations.map((entry, index) => parseIntegration(entry, index));
  const ids = new Set();
  for (const integration of integrations) {
    if (ids.has(integration.id)) throw new Error("Webhook config repeats an integration id.");
    ids.add(integration.id);
  }
  const received = integrations.filter((integration) => integration.webhook !== false);
  if (enabled && received.length === 0) throw new Error("Webhook config has no integrations.");
  const wantsHttps = received.some((integration) => integration.provider === "alertmanager");
  if (enabled && wantsHttps && (certFile === "" || keyFile === "")) {
    throw new Error("Alertmanager authentication requires HTTPS. Set tls.certFile and tls.keyFile. The receiver does not listen on the dashboard port.");
  }
  return { enabled, host, port, maxBodyBytes, tls: { certFile, keyFile }, integrations };
}

export async function loadWebhookConfig(file) {
  let text;
  try {
    text = await readFile(file, "utf8");
  } catch (error) {
    if (error.code === "ENOENT") {
      const missing = new Error(OFF_MISSING.trim());
      missing.code = "ENOENT";
      throw missing;
    }
    throw new Error("Webhook config could not be read.");
  }
  let raw;
  try {
    raw = JSON.parse(text);
  } catch {
    throw new Error("Webhook config is not JSON.");
  }
  return parseWebhookConfig(raw);
}

function integrationById(config, provider, id) {
  return config.integrations.find((integration) => integration.webhook !== false && integration.provider === provider && integration.id === id) ?? null;
}

function matchTarget(integration, alert) {
  const hits = [];
  for (const rule of integration.rules) {
    if (integration.provider === "pagerduty") {
      if (rule.serviceIds.includes(alert.serviceId)) hits.push(rule);
      continue;
    }
    const labels = alert.labels ?? {};
    const matched = Object.entries(rule.labels).every(([key, value]) => labels[key] === value);
    if (matched) hits.push(rule);
  }
  const targets = new Map();
  for (const rule of hits) targets.set(`${rule.cluster}\n${rule.namespace}`, rule);
  if (targets.size === 0) return { ok: false, reason: "no-match" };
  if (targets.size > 1) return { ok: false, reason: "ambiguous" };
  return { ok: true, rule: [...targets.values()][0] };
}

function configuredTarget(clusterConfig, rule) {
  let environment;
  try {
    environment = resolveCluster(clusterConfig, rule.cluster);
  } catch {
    return { ok: false, reason: "unknown-cluster" };
  }
  const allowed = new Set();
  if (environment.namespace) allowed.add(environment.namespace);
  for (const connect of environment.kafkaConnect ?? []) {
    if (connect.namespace) allowed.add(connect.namespace);
  }
  if (!allowed.has(rule.namespace)) return { ok: false, reason: "namespace-not-configured" };
  return { ok: true, environment, namespace: rule.namespace };
}

const LEAD = "Alert claim, not a measurement.";

// A withheld sentence is the whole field. It is not cut down to the room a
// clean name or claim would have had.
function boundField(value, max) {
  if (typeof value !== "string" || value === "") return "";
  if (value === WITHHELD) return WITHHELD;
  if (!value.includes(WITHHELD)) return oneLine(value, max);
  const bits = value.split(WITHHELD);
  const withheld = bits.length - 1;
  let room = Math.max(0, max - withheld * (WITHHELD.length + 1));
  const out = [];
  for (let index = 0; index < bits.length; index += 1) {
    if (index > 0) out.push(WITHHELD);
    const text = bits[index].trim() ? oneLine(bits[index], room) : "";
    if (!text) continue;
    out.push(text);
    room = Math.max(0, room - text.length - 1);
  }
  return out.join(" ");
}

const ALERT_NAMES = new Map([
  ["kafkaconsumerlag", "consumer lag"],
  ["kafkaconsumerlaghigh", "consumer lag high"],
  ["kafkahealthy", "healthy"],
  ["kafkabrokerdown", "broker down"],
  ["kafkapodnotready", "pod not ready"],
  ["kafkaunderreplicatedpartitions", "under replicated partitions"],
]);

const ALERT_SYMPTOMS = [
  ["strimzi-health", /\bunder replicat(?:ed|ion)(?: partitions?)?\b/g],
  ["pod-not-ready", /\b(?:brokers?(?: pods?)?|pods?) (?:\d+ )?(?:is |are )?(?:down|unavailable|not ready)\b/g],
  ["consumer-lag", /\b(?:consumer(?: group)?|group|kafka) lag\b|^(?:high )?lag\b/g],
];

// Mask identifiers before expanding aliases or separators. Keep the noun
// so "broker kafka-1 is down" and "group orders-indexer lag rising" still
// describe their own symptoms. Plain words such as "group lag" stay intact.
function maskIdentifier(match, noun, identifier) {
  if (/^not[\p{Dash_Punctuation}_]ready$/iu.test(identifier)) return match;
  if (/[\p{Quotation_Mark}`._\p{Dash_Punctuation}]/u.test(identifier)
      || ALERT_NAMES.has(identifier.toLowerCase())) return noun;
  return match;
}

// Normalize only the bounded, scrubbed copy used for matching. Alert names,
// titles and descriptions keep their original spelling in the report.
function symptomWords(field) {
  return (field || "")
    .replace(/\b(topic|group|pod|broker)\s+([`\p{Quotation_Mark}][^`\p{Quotation_Mark}]+[`\p{Quotation_Mark}]|[\p{L}\p{N}_]+(?:[.\p{Dash_Punctuation}][\p{L}\p{N}_]+)*)/giu, maskIdentifier)
    .toLowerCase()
    .replace(/\p{Dash_Punctuation}/gu, "-")
    .replace(/\bplaybook\s*:\s*[`\p{Quotation_Mark}]?(?:consumer-lag|pod-not-ready|strimzi-health|schema-registry|none)\b[`\p{Quotation_Mark}]?/gu, " ")
    .replace(/[\p{L}\p{N}_]+/gu, (token) => ALERT_NAMES.get(token) ?? token)
    .replace(/\b\w+(?:-\w+)+ lag(?= (?:is )?(?:growing|rising|high)\b)/g, "group lag")
    .replace(/[-_\s]+/g, " ");
}

function alertSymptoms(field) {
  const active = new Set();
  const inactive = new Set();
  const words = symptomWords(field);
  for (const part of words.split(/[,;!?]|\.(?!\d)|\bbut\b/)) {
    const clause = part.trim();
    for (const [playbook, symptom] of ALERT_SYMPTOMS) {
      for (const match of clause.matchAll(symptom)) {
        const before = clause.slice(0, match.index);
        const after = clause.slice(match.index + match[0].length);
        // A bare number after "partition" identifies it. Counts follow
        // a separator or verb, as in "partitions: 0" or "partitions are 0".
        const partitionId = / partitions?$/.test(match[0]) && /^ \d/.test(after);
        const absent = /\b(?:no|zero|0|healthy|recovered|resolved) $/.test(before)
          || (!partitionId && /^(?: *[:=] *| (?:is |are )?)(?:zero|0+(?:\.0+)?(?!\.\d)|healthy|recovered|resolved)\b/.test(after));
        if (absent) inactive.add(playbook);
        else active.add(playbook);
      }
    }
  }
  return { active, inactive, healthy: /\b(healthy|recovered|resolved)\b/.test(words) };
}

// Only choose report labels here. The generic classifier can enable a registry
// probe, so even an unmatched alert needs an explicit playbook.
export function alertPlaybook(name, claim) {
  const named = alertSymptoms(name);
  if (named.healthy && !named.active.size) return "none";
  const reported = alertSymptoms(claim);
  // A zero count in the description cancels only the corresponding alert
  // name. Other symptoms in the same description can still be active.
  return [...named.active].find((playbook) => !reported.inactive.has(playbook))
    ?? [...reported.active][0] ?? "none";
}

function describe(name, text) {
  const parts = [LEAD];
  for (const [label, value] of [["Alert name", name], ["Claim", text]]) {
    if (value) parts.push(`${label}: ${value}${/[.!?。！？…][\p{Pe}\p{Pf}"']*$/u.test(value) ? "" : "."}`);
  }
  return { claim: parts.join(" "), playbook: alertPlaybook(name, text) };
}

function claimFor(alert, outgoing) {
  if (alert.confirmed === true) return confirmedClaim(alert, outgoing);
  let name = typeof alert.alertname === "string" ? alert.alertname : "";
  let text = typeof alert.claim === "string" ? alert.claim : "";
  // The alert name and the claim are checked together before either is cut.
  if (name && text && name !== WITHHELD && text !== WITHHELD) {
    const pair = `${name} ${text}`;
    const dirty = outgoing ? outgoing.unsafe(pair) : credentialGuard().holds(pair);
    if (dirty) {
      name = WITHHELD;
      text = WITHHELD;
    }
  }
  return describe(boundField(name, 80), boundField(text, 240));
}

// alert-sources.mjs has checked and cut both fields of an alert from chat. The
// sentence that stands for a withheld one is not cut again.
function confirmedClaim(alert, outgoing) {
  const description = describe(alert.alertname, alert.claim);
  // Each field is clean by itself. When it is not any more beside the other one or
  // beside the sentence that follows, neither of them is shown.
  const joined = `${description.claim} Provider`;
  const clean = outgoing ? !outgoing.unsafe(joined) : scrubText(joined) === joined;
  return clean ? description : describe(alert.alertname && WITHHELD, alert.claim && WITHHELD);
}

function incidentFor(provider, integration, target, alert, truncated, outgoing) {
  const { claim, playbook } = claimFor(alert, outgoing);
  const textWith = (id) => [
    claim,
    `Provider: ${provider}. Integration: ${id}. Provider status: ${alert.kind}.`,
    "That status is the provider's word, not a verified recovery and not a harness measurement.",
    ...(truncated > 0 ? [`The provider truncated this group (${truncated} omitted). Omitted alerts were not fetched.`] : []),
  ].join(" ");
  return {
    source: provider,
    cluster: target.environment.name,
    namespace: target.namespace,
    playbook,
    text: textWith(integration.id),
    // Only for the check of a report from chat. See claim in chat-exit.mjs.
    ...(outgoing ? { neutral: textWith("id") } : {}),
  };
}

function occurrenceKey(provider, integrationId, occurrenceId, cluster, namespace) {
  return [provider, integrationId, occurrenceId, cluster, namespace].join("\n");
}

function reportPath(outbox, key) {
  const name = createHash("sha256").update(key).digest("hex").slice(0, 20);
  return path.join(outbox, "webhooks", `${name}.md`);
}

function notificationId(parts) {
  return createHash("sha256").update(parts.join("\n")).digest("hex").slice(0, 32);
}

function remember(record, id) {
  const list = Array.isArray(record.notifications) ? record.notifications : [];
  if (!list.includes(id)) list.push(id);
  record.notifications = list.slice(-32);
}

function emptyOccurrences() {
  return Object.create(null);
}

function emptyState() {
  return { version: 1, occurrences: emptyOccurrences() };
}

function stateRecord(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

// The store is read, locked and written under one name, the one behind every
// symbolic link, also before the store exists. When that name cannot be found, the
// caller stops: the path as given could be a second name with a lock of its own.
async function readState(stateFile) {
  const file = await canonicalPath(stateFile);
  try {
    const text = await readFile(file, "utf8");
    const parsed = JSON.parse(text);
    if (!stateRecord(parsed) || !stateRecord(parsed.occurrences)) {
      throw new Error("Webhook state could not be read.");
    }
    const occurrences = emptyOccurrences();
    for (const key of Object.keys(parsed.occurrences)) {
      const value = parsed.occurrences[key];
      if (!stateRecord(value)) throw new Error("Webhook state could not be read.");
      occurrences[key] = value;
    }
    return { version: 1, occurrences };
  } catch (error) {
    if (error.code === "ENOENT") return emptyState();
    if (error.message === "Webhook state could not be read.") throw error;
    throw new Error("Webhook state could not be read.");
  }
}

async function writeState(file, state) {
  await mkdir(path.dirname(file), { recursive: true });
  const temp = `${file}.${process.pid}.${randomBytes(6).toString("hex")}.tmp`;
  try {
    await writeFile(temp, JSON.stringify({ version: 1, occurrences: state.occurrences }), { encoding: "utf8", flag: "wx" });
    await rename(temp, file);
  } catch (error) {
    await unlink(temp).catch(() => {});
    throw error;
  }
}

// The lock of the store. While it is held no row changes, so what was read under it
// is still true. It comes last: whoever holds it takes no other lock, reads no
// cluster and sends no request. docs/chat-intake.md has the order of all locks.
export async function withOccurrenceLock(stateFile, fn, options) {
  return withStateLock(`${await canonicalPath(stateFile)}.lock`, fn, options);
}

// The one way a row changes. The lock is held for a read, a merge and a rename,
// never while a cluster is read, so the webhook receiver and the chat listener
// cannot drop each other's rows.
async function updateState(stateFile, change) {
  // Replacing the link itself would give the store a second name and lock.
  const file = await canonicalPath(stateFile);
  return withOccurrenceLock(file, async (lock) => {
    const state = await readState(file);
    const result = await change(state);
    if (!await lock.held()) throw new Error("The webhook state lock was lost.");
    await writeState(file, state);
    return result;
  });
}

function enqueue(runtime, fn) {
  const previous = runtime.queue || Promise.resolve();
  const run = previous.then(fn, fn);
  runtime.queue = run.then(() => undefined, () => undefined);
  return run;
}

function baseName(file) {
  return file ? path.basename(file) : "";
}

let reportSerial = 0;

async function publishReport(file, markdown) {
  await mkdir(path.dirname(file), { recursive: true });
  const temp = `${file}.${process.pid}.${reportSerial += 1}.tmp`;
  const body = `${markdown.endsWith("\n") ? markdown : `${markdown}\n`}<!-- webhook-report-complete -->\n`;
  await writeFile(temp, body, { encoding: "utf8", flag: "wx" });
  await rename(temp, file);
}

async function reportComplete(file) {
  try {
    const text = await readFile(file, "utf8");
    return text.includes("\n## Not checked\n") && text.endsWith("<!-- webhook-report-complete -->\n");
  } catch (error) {
    if (error.code === "ENOENT") return false;
    throw error;
  }
}

async function investigate(incident, runtime, file, truncated, scope) {
  const run = runtime.triage || triage;
  let report = await run(incident, {
    config: runtime.clusterConfig,
    noLlm: true,
    probeRegistry: false,
    cite: false,
    mappedOnly: true,
    now: runtime.now(),
    execImpl: runtime.execImpl,
    fetchImpl: runtime.fetchImpl,
    diskFetchImpl: runtime.fetchImpl,
    outbox: runtime.outbox,
    emitPackets: false,
    // Set by chat intake: what a report and a packet must not show.
    outgoing: runtime.outgoing,
  });
  if (!Array.isArray(report.gaps)) report.gaps = [];
  if (incident.playbook === "consumer-lag" && !report.gaps.includes(LAG_UNVERIFIED)) report.gaps.push(LAG_UNVERIFIED);
  const providerGap = "Provider status is the provider's word. It is not a verified recovery and not a harness measurement.";
  if (!report.gaps.includes(providerGap)) report.gaps.push(providerGap);
  if (truncated) {
    const truncatedGap = "The provider truncated this group. Omitted alerts were not fetched.";
    if (!report.gaps.includes(truncatedGap)) report.gaps.push(truncatedGap);
  }
  if (runtime.outgoing) report = { ...runtime.outgoing.lines(report), text: runtime.outgoing.claim(report.text, incident.neutral) };
  report.markdown = renderReport(report);
  if (scope && !await scope.held()) throw new Error("The lock for this alert was lost.");
  await publishReport(file, report.markdown);
  return file;
}

function publicAlertResult(result) {
  const out = { action: result.action, verifiedRecovery: false };
  if (result.reason) out.reason = result.reason;
  if (result.providerStatus) out.providerStatus = result.providerStatus;
  if (result.report) out.report = result.report;
  if (result.truncated) out.truncated = true;
  if (result.occurrenceId) out.occurrenceId = result.occurrenceId;
  return out;
}

function eventAlreadySeen(record, alert) {
  return Boolean(alert.eventId) && Array.isArray(record?.eventIds) && record.eventIds.includes(alert.eventId);
}

function instantKey(value) {
  const match = /^(.*)\.(\d+)Z$/.exec(value);
  if (!match) return value;
  return `${match[1]}.${match[2].padEnd(9, "0")}Z`;
}

function mayApplyStatus(record, alert) {
  if (!record || record.providerStatus === "resolved") return false;
  // The provider's own API said resolved just now. Its timestamps are whole
  // seconds, so one must not lose to a webhook event from the same second.
  if (alert.confirmed === true && alert.kind === "resolved") return true;
  if (eventAlreadySeen(record, alert)) return false;
  if (alert.occurredAt && record.lastEventAt && record.providerStatus) {
    const incoming = instantKey(alert.occurredAt);
    const seenAt = instantKey(record.lastEventAt);
    // Older than the stored instant does not apply. Equal instants are a tie.
    if (incoming < seenAt) return false;
    if (incoming === seenAt) {
      // Firing must not overwrite a recorded status at the same instant.
      if (alert.kind === "firing") return false;
      // Resolution wins the tie, including against acknowledgement.
      if (alert.kind === "resolved") return true;
      // Acknowledgement or unacknowledgement replaces only a firing status.
      return record.providerStatus === "firing";
    }
  }
  return true;
}

function noteEvent(record, alert, applyTime) {
  if (alert.eventId) {
    const ids = Array.isArray(record.eventIds) ? record.eventIds.filter((id) => typeof id === "string") : [];
    if (!ids.includes(alert.eventId)) ids.push(alert.eventId);
    record.eventIds = ids.slice(-64);
  }
  // The watermark follows an applied status. A skipped report must not move it.
  if (applyTime && alert.occurredAt && (!record.lastEventAt || instantKey(alert.occurredAt) > instantKey(record.lastEventAt))) {
    record.lastEventAt = alert.occurredAt;
  }
}

const MILLISECOND = /^(.*\.\d{3})\d{6}Z$/;

// Two ids of one provider that can be the same occurrence: a PagerDuty id has to
// be equal, and a fingerprint with a start has to be equal down to a millisecond.
function sameMillisecond(provider, left, right) {
  if (provider === "pagerduty") return left === right;
  const wanted = MILLISECOND.exec(right)?.[1];
  return wanted !== undefined && MILLISECOND.exec(left)?.[1] === wanted;
}

// The stored rows of one target that can be about an alert, with their keys.
function rowsInMillisecond(state, { provider, integrationId, cluster, namespace }, alert) {
  return Object.entries(state.occurrences).filter(([, row]) => row.provider === provider
    && row.integrationId === integrationId
    && row.lookupId === alert.lookupId
    && row.cluster === cluster
    && row.namespace === namespace
    && typeof row.occurrenceId === "string"
    && sameMillisecond(provider, row.occurrenceId, alert.occurrenceId));
}

// Whether a chat message can be about the one row of its millisecond. The API has
// confirmed the millisecond only. Digits below it are the message's own word, so
// they have to be the row's, or none.
function chatMayJoin(row, occurrenceId) {
  return !row.conflicting
    && (occurrenceId.endsWith("000000Z") || row.occurrenceId === occurrenceId || row.webhookOccurrenceId === occurrenceId);
}

const chatTouched = (row) => row.chat === true || typeof row.webhookOccurrenceId === "string";

// Which stored row an alert belongs to. This is the one place that decides it,
// once before a triage and again inside the locked write that ends it.
//
// Chat: a message joins the only row of its millisecond, resolved or not, when
// chatMayJoin says so, and the row keeps its own id. Any other stored row there
// leaves the message for a person, and no stored row changes.
//
// Webhook: a body carries every digit, and another start is another occurrence.
// - A row that recorded this very start comes first, then the row whose own id has
//   these digits, unless another webhook start was recorded there.
// - One row can be joined with other digits: a chat row whose message had none
//   below a millisecond, while it is alone and no webhook has claimed it.
// - Anything else is a new row. When chat has touched a row of that millisecond,
//   the new one is a second start beside it, and all of them conflict.
// The id of a stored row never changes, because an approval or a finished runbook
// step may name it. When a second start has the digits of a chat row that another
// webhook claimed, it gets a key and an incident id of its own.
export function occurrenceRow(state, identity, alert) {
  const { provider, integrationId, cluster, namespace } = identity;
  const own = occurrenceKey(provider, integrationId, alert.occurrenceId, cluster, namespace);
  const fresh = { ok: true, occurrenceId: alert.occurrenceId, key: own };
  if (provider === "pagerduty") return fresh;
  const near = rowsInMillisecond(state, identity, alert);
  const stored = ([key, row]) => ({ ok: true, occurrenceId: row.occurrenceId, key });
  if (alert.confirmed === true) {
    if (near.length === 0) return fresh;
    if (near.length > 1 || !chatMayJoin(near[0][1], alert.occurrenceId)) return { ok: false, reason: "ambiguous-occurrence" };
    return stored(near[0]);
  }
  const claimed = near.find(([, row]) => row.webhookOccurrenceId === alert.occurrenceId);
  if (claimed) return stored(claimed);
  const direct = state.occurrences[own];
  if (direct && !direct.webhookOccurrenceId) return fresh;
  if (near.length === 1) {
    const [, row] = near[0];
    if (row.webhookOccurrenceId === "" && !row.conflicting && row.occurrenceId.endsWith("000000Z")) return stored(near[0]);
  }
  return { ...fresh, key: direct ? `${own}\n${SECOND_START}` : own, second: near.some(([, row]) => chatTouched(row)) };
}

// What tells the second row apart when two rows have the same digits.
const SECOND_START = "second-start";

// Two starts in the millisecond of a chat row. Nobody can say which of them the
// chat message was about, so neither may authorize anything. It is never undone.
function markConflict(state, identity, alert) {
  const near = rowsInMillisecond(state, identity, alert);
  if (near.some(([, row]) => chatTouched(row))) for (const [, row] of near) row.conflicting = true;
}

// One chat message about one alert. It does not hold the occurrence id, which
// can turn out to be another one, or the status.
function chatNotice(integration, lookupId, noticeId) {
  return notificationId([integration.provider, integration.id, "chat", lookupId, noticeId]);
}

// What the store knows about an alert a chat message names: the occurrence this
// very message was already handled for, the one occurrence it can be about, and
// whether rows are there that leave that open. The target is not known here, so
// rows of every target count.
export async function knownToChat(stateFile, integration, ref, noticeId) {
  const state = await readState(stateFile);
  const rows = Object.values(state.occurrences).filter((row) => row.provider === integration.provider
    && row.integrationId === integration.id
    && row.lookupId === ref.lookupId
    && sameMillisecond(integration.provider, String(row.occurrenceId), ref.occurrenceId));
  const notice = chatNotice(integration, ref.lookupId, noticeId);
  const handled = rows.find((row) => Array.isArray(row.notifications) && row.notifications.includes(notice));
  const stored = rows.length === 1 && (integration.provider === "pagerduty" || chatMayJoin(rows[0], ref.occurrenceId)) ? rows[0].occurrenceId : "";
  return { handled: handled?.occurrenceId ?? "", stored, unclear: rows.length > 0 && !stored };
}

// The finished report of a row, or "". Once chat intake has touched a row, what
// the row recorded counts, whatever outbox this process writes to and whether or
// not the file is still there. A row only webhooks have touched is judged by the
// file in the current outbox, as before.
async function finishedReport(file, row, alert) {
  if ((alert.confirmed === true || row?.chat === true) && typeof row?.reportFile === "string" && row.reportFile) return row.reportFile;
  return await reportComplete(file) ? file : "";
}

async function applyAlert(runtime, integration, incoming, truncated) {
  const mapped = matchTarget(integration, incoming);
  if (!mapped.ok) return { action: "rejected", reason: mapped.reason, truncated: truncated > 0 };
  const target = configuredTarget(runtime.clusterConfig, mapped.rule);
  if (!target.ok) return { action: "rejected", reason: target.reason, truncated: truncated > 0 };
  const identity = {
    provider: integration.provider,
    integrationId: integration.id,
    cluster: target.environment.name,
    namespace: target.namespace,
  };
  const run = (scope) => applyMapped(runtime, integration, identity, target, incoming, truncated, scope);
  if (incoming.kind !== "firing") return run();
  // Two processes that receive one firing alert meet here. The second waits for
  // the first one's report and then finds it finished. The lock sits beside the
  // store, which both share even when their outboxes differ, and covers one
  // fingerprint or incident on one target.
  const scope = occurrenceKey(identity.provider, identity.integrationId, incoming.lookupId, identity.cluster, identity.namespace);
  const lock = await lockAlert(runtime, scope, incoming);
  try {
    return await run(lock);
  } finally {
    await lock.release();
  }
}

async function lockAlert(runtime, scope, alert) {
  const wait = { timeoutMs: TRIAGE_WAIT_MS };
  try {
    return await acquireFileLock(`${await canonicalPath(runtime.stateFile)}.${path.basename(reportPath("", scope), ".md")}.lock`, wait);
  } catch (error) {
    // The receiver still writes its report when the state folder is read-only, so
    // it locks beside the report then. Nobody can record a row in that folder.
    if (alert.confirmed === true || !["EACCES", "EPERM", "EROFS"].includes(error?.code)) throw error;
    return acquireFileLock(reportPath(runtime.outbox, scope).replace(/\.md$/, ".lock"), wait);
  }
}

async function applyMapped(runtime, integration, identity, target, alert, truncated, scope) {
  for (;;) {
    const result = await applyOnce(runtime, integration, identity, target, alert, truncated, scope);
    // Another process took the row this alert was judged by. Judge it again.
    if (result) return result;
  }
}

async function applyOnce(runtime, integration, identity, target, alert, truncated, scope) {
  const { provider, integrationId, cluster, namespace } = identity;
  const fromChat = alert.confirmed === true;
  const before = await readState(runtime.stateFile);
  const first = occurrenceRow(before, identity, alert);
  if (!first.ok) return { action: "rejected", reason: first.reason, truncated: truncated > 0 };
  const file = reportPath(runtime.outbox, first.key);
  const note = fromChat
    ? chatNotice(integration, alert.lookupId, alert.noticeId)
    : notificationId([provider, integrationId, alert.occurrenceId, alert.kind, alert.noticeId]);
  const doneBefore = await finishedReport(file, before.occurrences[first.key], alert);
  // Report deduplication is separate from status ordering. A finished report
  // is not written again. Status still follows the event instant, including a
  // later trigger. A resolved occurrence is never triaged. Acknowledgement
  // before the first trigger does not read the cluster; the older firing still
  // writes the missing report and leaves that newer acknowledgement.
  const wroteReport = alert.kind === "firing" && !doneBefore && before.occurrences[first.key]?.providerStatus !== "resolved";
  if (wroteReport) {
    // The first row stops authorizing before the cluster is read, not after it.
    if (first.second) {
      await updateState(runtime.stateFile, (state) => {
        if (occurrenceRow(state, identity, alert).second) markConflict(state, identity, alert);
      });
    }
    const incident = incidentFor(provider, integration, target, alert, truncated, runtime.outgoing);
    // Each provider field was withheld on its own, before this sentence was
    // built. A configured value can still be whole only once the claim sits
    // beside the provider sentence. Replace that value and keep the words
    // around it. Chat intake withholds the whole field in that case.
    if (!runtime.outgoing) incident.text = redactConfigured(incident.text, configuredSecrets(runtime));
    await investigate(incident, runtime, file, truncated > 0, scope);
  }
  // The row is looked up again under the lock. While kubectl ran, another process
  // may have recorded a resolution or another start. A recorded resolution stays.
  return updateState(runtime.stateFile, async (state) => {
    const place = occurrenceRow(state, identity, alert);
    const other = state.occurrences[first.key]?.reportFile;
    const taken = typeof other === "string" && other !== "" && path.resolve(other) === path.resolve(file);
    if (!place.ok) {
      // The report belongs to no row. It gets a name no row looks for.
      if (wroteReport && !taken) await rename(file, reportPath(runtime.outbox, `${first.key}\nno-row\n${note}`));
      return { action: "rejected", reason: wroteReport ? "ambiguous-after-triage" : place.reason, truncated: truncated > 0 };
    }
    if (place.key !== first.key && !wroteReport) return null;
    const prior = state.occurrences[place.key];
    // A report is named after its row. When the triage ended on another row than it
    // began with, the report moves there, so the row it was named after can never
    // find it. If that row has taken it meanwhile, this alert needs its own.
    let reportFile = file;
    if (!wroteReport) {
      reportFile = await finishedReport(file, prior, alert);
      if (doneBefore && !reportFile && alert.kind === "firing") return null;
    } else if (place.key !== first.key) {
      if (taken) return null;
      reportFile = reportPath(runtime.outbox, place.key);
      await rename(file, reportFile);
    }
    const ordinary = occurrenceKey(provider, integrationId, place.occurrenceId, cluster, namespace);
    const incidentId = `${provider}:${place.occurrenceId}${place.key === `${ordinary}\n${SECOND_START}` ? `:${SECOND_START}` : ""}`;
    const truncatedFlag = truncated > 0 || prior?.truncated === true;
    const seen = eventAlreadySeen(prior, alert);
    const previousStatus = prior?.providerStatus || "";
    const keepStatus = Boolean(prior) && !mayApplyStatus(prior, alert);
    const record = prior ?? {
      provider,
      integrationId,
      occurrenceId: place.occurrenceId,
      lookupId: alert.lookupId,
      cluster,
      namespace,
      incidentId,
      createdAt: runtime.now().toISOString(),
      notifications: [],
      reportFile: "",
      verifiedRecovery: false,
      ...(fromChat && provider !== "pagerduty" ? { webhookOccurrenceId: "" } : {}),
      ...(place.second ? { webhookOccurrenceId: alert.occurrenceId } : {}),
    };
    if (fromChat) record.chat = true;
    else if (record.webhookOccurrenceId === "") record.webhookOccurrenceId = alert.occurrenceId;
    // Point at a report only after this event wrote one, or when a complete
    // report is already on disk. A resolved occurrence with no report stays empty.
    if (reportFile) record.reportFile = reportFile;
    else if (typeof record.reportFile !== "string") record.reportFile = "";
    record.incidentId = incidentId;
    if (!keepStatus) {
      record.providerStatus = alert.kind;
      if (alert.kind === "resolved") record.resolvedAt = runtime.now().toISOString();
      if (alert.kind === "acknowledged") record.acknowledgedAt = runtime.now().toISOString();
    } else if (previousStatus === "resolved") {
      record.lateEvents = (record.lateEvents || 0) + 1;
    }
    record.verifiedRecovery = false;
    record.truncated = truncatedFlag;
    record.updatedAt = runtime.now().toISOString();
    noteEvent(record, alert, !keepStatus);
    remember(record, note);
    state.occurrences[place.key] = record;
    if (place.second) markConflict(state, identity, alert);
    let action;
    if (wroteReport) action = "investigated";
    else if (previousStatus === "resolved" && alert.kind !== "resolved") action = "late";
    else if (previousStatus === "resolved" || alert.kind === "firing" || seen) action = "duplicate";
    else action = "recorded";
    const result = {
      action,
      providerStatus: record.providerStatus,
      report: baseName(record.reportFile),
      reportFile: record.reportFile,
      occurrenceId: place.occurrenceId,
      truncated: truncatedFlag,
    };
    if (action === "late") result.reason = "A resolved occurrence was not reopened.";
    return result;
  });
}

// Chat intake comes in here, with an alert built from the provider's own API
// answer. It gets the same mapping, deduplication, triage and row as a webhook.
export function applyConfirmedAlert(runtime, integration, alert) {
  return enqueue(runtime, () => applyAlert(runtime, integration, { ...alert, confirmed: true }, 0));
}

function truncatedCount(value) {
  if (value === undefined) return 0;
  if (!Number.isInteger(value) || value < 0 || value > 100000) throw fail(400, "malformed");
  return value;
}

export function normalizeTimestamp(value) {
  if (typeof value !== "string" || value.length < 20 || value.length > 35) return "";
  const match = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(\.(\d{1,9}))?(Z|[+-](\d{2}):(\d{2}))$/.exec(value);
  if (!match) return "";
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const hour = Number(match[4]);
  const minute = Number(match[5]);
  const second = Number(match[6]);
  const digits = match[8] || "";
  const millis = Number((digits + "000").slice(0, 3));
  const fraction = `${digits}000000000`.slice(0, 9);
  const zone = match[9];
  let offsetMinutes = 0;
  if (zone !== "Z") {
    const sign = zone.startsWith("-") ? -1 : 1;
    const offsetHour = Number(match[10]);
    const offsetMinute = Number(match[11]);
    if (offsetHour > 23 || offsetMinute > 59) return "";
    offsetMinutes = sign * (offsetHour * 60 + offsetMinute);
  }
  if (month < 1 || month > 12 || day < 1 || day > 31 || hour > 23 || minute > 59 || second > 59) return "";
  const utc = Date.UTC(year, month - 1, day, hour, minute, second, millis) - offsetMinutes * 60_000;
  if (!Number.isFinite(utc)) return "";
  const check = new Date(utc + offsetMinutes * 60_000);
  if (
    check.getUTCFullYear() !== year
    || check.getUTCMonth() !== month - 1
    || check.getUTCDate() !== day
    || check.getUTCHours() !== hour
    || check.getUTCMinutes() !== minute
    || check.getUTCSeconds() !== second
    || check.getUTCMilliseconds() !== millis
  ) return "";
  const parsed = Date.parse(value);
  if (!Number.isFinite(parsed) || parsed !== utc) return "";
  // Nine digits, zero-padded, so the string sorts in chronological order.
  const iso = new Date(utc).toISOString();
  return iso.replace(/\.\d{3}Z$/, `.${fraction}Z`);
}

function extractGroupAlert(raw, allowed, guard) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) throw fail(400, "malformed");
  if (raw.status !== "firing" && raw.status !== "resolved") throw fail(400, "malformed");
  if (typeof raw.fingerprint !== "string" || !FINGERPRINT.test(raw.fingerprint)) throw fail(400, "malformed");
  const startsAt = normalizeTimestamp(raw.startsAt);
  if (!startsAt) throw fail(400, "malformed");
  const labels = pickLabels(raw.labels, allowed);
  const given = raw.labels && typeof raw.labels.alertname === "string" ? raw.labels.alertname : "";
  return {
    kind: raw.status,
    occurrenceId: `${raw.fingerprint}:${startsAt}`,
    lookupId: raw.fingerprint,
    noticeId: `${raw.status}:${startsAt}`,
    labels,
    alertname: given && guard.holds(given) ? WITHHELD : (typeof labels.alertname === "string" ? labels.alertname : ""),
    claim: annotationText(raw.annotations, guard),
    serviceId: "",
  };
}

function extractGrafana(body, integration, guard) {
  let parsed;
  try {
    parsed = JSON.parse(body.toString("utf8"));
  } catch {
    throw fail(400, "malformed");
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed) || !Array.isArray(parsed.alerts)) throw fail(400, "malformed");
  if (parsed.alerts.length === 0 || parsed.alerts.length > MAX_ALERTS) throw fail(400, "malformed");
  const truncated = truncatedCount(parsed.truncatedAlerts);
  const allowed = allowedLabelKeys(integration);
  return { alerts: parsed.alerts.map((alert) => extractGroupAlert(alert, allowed, guard)), truncated };
}

function extractAlertmanager(body, integration, guard) {
  return extractGrafana(body, integration, guard);
}

function extractPagerDuty(body, guard) {
  let parsed;
  try {
    parsed = JSON.parse(body.toString("utf8"));
  } catch {
    throw fail(400, "malformed");
  }
  const event = parsed?.event;
  if (!event || typeof event !== "object" || Array.isArray(event)) throw fail(400, "malformed");
  if (typeof event.event_type !== "string" || !Object.hasOwn(PD_KIND, event.event_type)) {
    if (typeof event.event_type !== "string") throw fail(400, "malformed");
    return { alerts: [], ignored: true, truncated: 0 };
  }
  const kind = PD_KIND[event.event_type];
  if (kind !== "firing" && kind !== "acknowledged" && kind !== "unacknowledged" && kind !== "resolved") {
    return { alerts: [], ignored: true, truncated: 0 };
  }
  const data = event.data;
  if (!data || typeof data !== "object" || Array.isArray(data)) throw fail(400, "malformed");
  if (typeof event.id !== "string" || !PD_EVENT_ID.test(event.id)) throw fail(400, "malformed");
  const occurredAt = normalizeTimestamp(event.occurred_at);
  if (!occurredAt) throw fail(400, "malformed");
  if (typeof data.id !== "string" || !SERVICE_ID.test(data.id)) throw fail(400, "malformed");
  const serviceId = data.service?.id;
  if (typeof serviceId !== "string" || !SERVICE_ID.test(serviceId)) throw fail(400, "malformed");
  return {
    alerts: [{
      kind,
      occurrenceId: data.id,
      lookupId: data.id,
      noticeId: event.id,
      eventId: event.id,
      occurredAt,
      labels: Object.create(null),
      alertname: "",
      claim: typeof data.title === "string" && guard.holds(data.title) ? WITHHELD : oneLine(data.title, 240),
      serviceId,
    }],
    truncated: 0,
  };
}

function authenticate(integration, headers, body, encrypted, env, now) {
  if (integration.provider === "grafana") verifyGrafana(integration, headers, body, env, now);
  else if (integration.provider === "pagerduty") verifyPagerDuty(integration, headers, body, env);
  else verifyAlertmanager(integration, headers, encrypted, env);
}

export async function handleWebhookRequest(request, runtime) {
  const method = String(request.method || "").toUpperCase();
  if (method !== "POST") return { status: 405, body: { ok: false, reason: "method-not-allowed" } };
  if (request.oversized) return { status: 413, body: { ok: false, reason: "oversized" } };
  const body = Buffer.isBuffer(request.body) ? request.body : Buffer.alloc(0);
  if (body.length > runtime.config.maxBodyBytes) return { status: 413, body: { ok: false, reason: "oversized" } };
  let pathname = "";
  try {
    pathname = new URL(request.path || "/", "http://127.0.0.1").pathname;
  } catch {
    return { status: 404, body: { ok: false, reason: "unknown-integration" } };
  }
  const route = /^\/webhooks\/(grafana|pagerduty|alertmanager)\/([a-z0-9][a-z0-9-]{0,63})$/.exec(pathname);
  if (!route) return { status: 404, body: { ok: false, reason: "unknown-integration" } };
  const integration = integrationById(runtime.config, route[1], route[2]);
  if (!integration) return { status: 404, body: { ok: false, reason: "unknown-integration" } };
  const now = runtime.now();
  try {
    authenticate(integration, request.headers || {}, body, request.encrypted === true, runtime.env || {}, now);
  } catch (error) {
    const reason = error.reason || "unauthorized";
    runtime.logger?.({ provider: integration.provider, integration: integration.id, result: reason, status: error.status || 401 });
    return { status: error.status || 401, body: { ok: false, reason } };
  }
  let extracted;
  try {
    const guard = credentialGuard(configuredSecrets(runtime));
    if (integration.provider === "grafana") extracted = extractGrafana(body, integration, guard);
    else if (integration.provider === "pagerduty") extracted = extractPagerDuty(body, guard);
    else extracted = extractAlertmanager(body, integration, guard);
  } catch (error) {
    const reason = error.reason || "malformed";
    runtime.logger?.({ provider: integration.provider, integration: integration.id, result: reason, status: error.status || 400 });
    return { status: error.status || 400, body: { ok: false, reason } };
  }
  if (extracted.ignored) {
    runtime.logger?.({ provider: integration.provider, integration: integration.id, result: "ignored", status: 200 });
    return { status: 200, body: { ok: true, results: [{ action: "ignored", verifiedRecovery: false }] } };
  }
  try {
    const results = await enqueue(runtime, async () => {
      const applied = [];
      for (const alert of extracted.alerts) {
        applied.push(await applyAlert(runtime, integration, alert, extracted.truncated));
      }
      return applied;
    });
    const rejected = results.every((result) => result.action === "rejected");
    const status = rejected ? 422 : 200;
    for (const result of results) {
      runtime.logger?.({
        provider: integration.provider,
        integration: integration.id,
        result: result.action === "rejected" ? result.reason : result.action,
        status,
      });
    }
    return {
      status,
      body: {
        ok: !rejected,
        results: results.map(publicAlertResult),
      },
    };
  } catch {
    runtime.logger?.({ provider: integration.provider, integration: integration.id, result: "internal", status: 500 });
    return { status: 500, body: { ok: false, reason: "internal" } };
  }
}

function readLimited(req, max) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    let settled = false;
    const finish = (value) => {
      if (settled) return;
      settled = true;
      resolve(value);
    };
    req.on("data", (chunk) => {
      if (settled) return;
      size += chunk.length;
      if (size > max) {
        chunks.length = 0;
        finish({ oversized: true, body: Buffer.alloc(0) });
        req.resume();
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => finish({ oversized: false, body: Buffer.concat(chunks) }));
    req.on("error", (error) => {
      if (!settled) reject(error);
    });
  });
}

async function onRequest(req, res, config, runtime) {
  const encrypted = req.socket?.encrypted === true;
  if (String(req.method || "").toUpperCase() !== "POST") {
    const payload = JSON.stringify({ ok: false, reason: "method-not-allowed" });
    res.writeHead(405, { "content-type": "application/json; charset=utf-8", "content-length": Buffer.byteLength(payload) });
    res.end(payload);
    req.resume();
    return;
  }
  let read;
  try {
    const declared = Number(req.headers["content-length"]);
    if (Number.isFinite(declared) && declared > config.maxBodyBytes) {
      read = { oversized: true, body: Buffer.alloc(0) };
      req.resume();
    } else {
      read = await readLimited(req, config.maxBodyBytes);
    }
  } catch {
    const payload = JSON.stringify({ ok: false, reason: "malformed" });
    res.writeHead(400, { "content-type": "application/json; charset=utf-8" });
    res.end(payload);
    return;
  }
  const result = await handleWebhookRequest({
    method: req.method,
    path: req.url,
    headers: req.headers,
    body: read.body,
    oversized: read.oversized,
    encrypted,
  }, runtime);
  const payload = JSON.stringify(result.body);
  res.writeHead(result.status, {
    "content-type": "application/json; charset=utf-8",
    "content-length": Buffer.byteLength(payload),
  });
  res.end(payload);
}

export async function startWebhookServer(config, runtime, tlsMaterial) {
  const server = tlsMaterial
    ? https.createServer({ cert: tlsMaterial.cert, key: tlsMaterial.key }, (req, res) => {
      onRequest(req, res, config, runtime).catch(() => {
        if (!res.headersSent) res.writeHead(500, { "content-type": "application/json; charset=utf-8" });
        res.end(JSON.stringify({ ok: false, reason: "internal" }));
      });
    })
    : http.createServer((req, res) => {
      onRequest(req, res, config, runtime).catch(() => {
        if (!res.headersSent) res.writeHead(500, { "content-type": "application/json; charset=utf-8" });
        res.end(JSON.stringify({ ok: false, reason: "internal" }));
      });
    });
  server.requestTimeout = 10_000;
  server.headersTimeout = 5_000;
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(config.port, config.host, () => resolve());
  });
  return server;
}

function receiverRecord(item) {
  if (!item || typeof item !== "object" || Array.isArray(item)) return false;
  if (item.verifiedRecovery !== false) return false;
  if (typeof item.provider !== "string" || !PROVIDERS.has(item.provider)) return false;
  if (typeof item.integrationId !== "string" || !ID_PATTERN.test(item.integrationId)) return false;
  if (typeof item.occurrenceId !== "string" || item.occurrenceId.length === 0 || item.occurrenceId.length > 180) return false;
  if (typeof item.lookupId !== "string" || item.lookupId.length === 0 || item.lookupId.length > 128) return false;
  if (item.occurrenceId !== item.lookupId && !item.occurrenceId.startsWith(`${item.lookupId}:`)) return false;
  if (typeof item.cluster !== "string" || !ID_PATTERN.test(item.cluster)) return false;
  if (typeof item.namespace !== "string" || !ID_PATTERN.test(item.namespace)) return false;
  if (item.incidentId !== `${item.provider}:${item.occurrenceId}`) return false;
  if (typeof item.providerStatus !== "string" || item.providerStatus.length === 0) return false;
  if (!Array.isArray(item.notifications) || item.notifications.length === 0) return false;
  if (!item.notifications.every((id) => typeof id === "string" && /^[a-f0-9]{32}$/.test(id))) return false;
  return true;
}

export async function trustedOccurrence(stateFile, incidentId, binding = null) {
  if (typeof incidentId !== "string" || incidentId.length === 0 || incidentId.length > 201) return null;
  const state = await readState(stateFile);
  let matches = Object.values(state.occurrences).filter((item) => receiverRecord(item) && item.incidentId === incidentId);
  if (binding && typeof binding === "object" && !Array.isArray(binding)) {
    const integrationId = typeof binding.integrationId === "string" ? binding.integrationId : "";
    const cluster = typeof binding.cluster === "string" ? binding.cluster : "";
    const namespace = typeof binding.namespace === "string" ? binding.namespace : "";
    if (integrationId) matches = matches.filter((item) => item.integrationId === integrationId);
    if (cluster) matches = matches.filter((item) => item.cluster === cluster);
    if (namespace) matches = matches.filter((item) => item.namespace === namespace);
  }
  // Two integrations can share a provider occurrence id. Returning the first row
  // would let one target authorize the other. Zero or several rows is not a match.
  if (matches.length !== 1) return null;
  // Two starts share the millisecond of a chat message. See occurrenceRow.
  if (matches[0].conflicting) return null;
  return matches[0];
}

export const CONFLICT_NOTE = "Another alert start shares its millisecond with a chat message, so nobody can say which start a decision was about. Handle both by hand.";

// Whether an incident id names a conflicting row. The target only chooses between
// rows that share the id. One that fits none of them hides no conflict.
export async function conflictingOccurrence(stateFile, incident) {
  const state = await readState(stateFile);
  const rows = Object.values(state.occurrences).filter((row) => row.incidentId === incident.id);
  const named = rows.filter((row) => ["integrationId", "cluster", "namespace"].every((name) => {
    const wanted = typeof incident[name] === "string" ? incident[name].trim() : "";
    return !wanted || wanted === row[name];
  }));
  return (named.length > 0 ? named : rows).some((row) => row.conflicting);
}

export async function lookupOccurrences(stateFile, source, id) {
  if (!PROVIDERS.has(source)) throw new Error("--source is grafana, pagerduty, or alertmanager.");
  if (typeof id !== "string" || id.length === 0 || id.length > 128) throw new Error("--id was refused.");
  const state = await readState(stateFile);
  return Object.values(state.occurrences)
    .filter((item) => item && item.provider === source && item.lookupId === id)
    .sort((a, b) => String(a.createdAt).localeCompare(String(b.createdAt)));
}

export function formatLookup(source, id, occurrences) {
  if (occurrences.length === 0) return `No webhook occurrence for ${source} ${id}.\n`;
  const lines = [`${source} ${id}: ${occurrences.length} occurrence(s). Verified recovery is never taken from the provider.`];
  for (const item of occurrences) {
    lines.push([
      `- occurrence ${item.occurrenceId}`,
      ...(item.webhookOccurrenceId && item.webhookOccurrenceId !== item.occurrenceId ? [`  webhook start: ${String(item.webhookOccurrenceId).slice(id.length + 1)}`] : []),
      `  incident: ${item.incidentId || "(none)"}`,
      `  cluster ${item.cluster} namespace ${item.namespace}`,
      `  provider status: ${item.providerStatus}`,
      "  verified recovery: no",
      `  report: ${item.reportFile || "(none)"}`,
      `  truncated: ${item.truncated ? "yes" : "no"}`,
      ...(item.conflicting ? [`  conflicting: yes. ${CONFLICT_NOTE}`] : []),
    ].join("\n"));
  }
  return `${lines.join("\n")}\n`;
}

function flagValue(flags, name) {
  const value = flags[name];
  if (value === undefined) return "";
  if (value === true) throw new Error(`--${name} needs a value.`);
  return String(value);
}

async function assertSecrets(config, env) {
  if (!config.enabled) return;
  for (const integration of config.integrations) {
    if (integration.webhook === false) continue;
    if (!envValue(env, integration.secretEnv)) {
      throw new Error(`The webhook secret for integration ${integration.id} is unset.`);
    }
  }
}

async function loadTls(config) {
  if (!config.tls.certFile) return null;
  const cert = await readFile(config.tls.certFile);
  const key = await readFile(config.tls.keyFile);
  return { cert, key };
}

export async function postSignedDelivery({ config, integration, body, env, now = new Date() }) {
  if (config.host !== "127.0.0.1" && config.host !== "::1") {
    throw new Error("Webhook delivery stays on loopback.");
  }
  const headers = { "content-type": "application/json" };
  if (integration.provider === "grafana") {
    const timestamp = String(Math.floor(now.getTime() / 1000));
    headers[integration.signatureHeader] = signGrafana(envValue(env, integration.secretEnv), timestamp, body);
    headers[integration.timestampHeader] = timestamp;
  } else if (integration.provider === "pagerduty") {
    headers["X-PagerDuty-Signature"] = `v1=${signPagerDuty(envValue(env, integration.secretEnv), body)}`;
  } else {
    headers.Authorization = `Bearer ${envValue(env, integration.secretEnv)}`;
  }
  const tls = config.tls.certFile ? { ca: await readFile(config.tls.certFile) } : null;
  if (integration.provider === "alertmanager" && !tls) {
    throw new Error("Alertmanager delivery requires the receiver's TLS certificate.");
  }
  const port = config.port;
  const requestPath = `/webhooks/${integration.provider}/${integration.id}`;
  const mod = tls ? https : http;
  return new Promise((resolve, reject) => {
    const req = mod.request({
      host: config.host === "::1" ? "::1" : "127.0.0.1",
      port,
      path: requestPath,
      method: "POST",
      headers,
      timeout: 10_000,
      ca: tls?.ca,
      servername: "localhost",
    }, (res) => {
      const chunks = [];
      res.on("data", (chunk) => chunks.push(chunk));
      res.on("end", () => resolve({ status: res.statusCode, body: Buffer.concat(chunks).toString("utf8") }));
    });
    req.on("error", reject);
    req.on("timeout", () => req.destroy(new Error("The webhook receiver did not answer.")));
    req.end(body);
  });
}

export async function runWebhookCommand({ positionals, flags, stdout, stderr, env, loadClusters }) {
  const sub = positionals[0] || "";
  const configPath = flagValue(flags, "config") || path.resolve("config/webhooks.json");
  const stateFile = flagValue(flags, "state") || path.resolve(".state/webhooks.json");
  const outbox = flagValue(flags, "outbox") || path.resolve("outbox");
  if (sub === "lookup") {
    const source = flagValue(flags, "source");
    const id = flagValue(flags, "id");
    if (!source || !id) throw new Error("webhooks lookup needs --source and --id.");
    const found = await lookupOccurrences(stateFile, source, id);
    stdout(formatLookup(source, id, found));
    return found.length === 0 ? 1 : 0;
  }
  if (sub !== "serve" && sub !== "deliver") {
    throw new Error("webhooks takes serve, lookup, or deliver.");
  }
  let config;
  try {
    config = await loadWebhookConfig(configPath);
  } catch (error) {
    if (error.code === "ENOENT" && sub === "serve") {
      stdout(OFF_MISSING);
      return 0;
    }
    throw error;
  }
  if (sub === "serve" && !config.enabled) {
    stdout(OFF_DISABLED);
    return 0;
  }
  if (sub === "deliver") {
    const fixture = flagValue(flags, "fixture");
    const integrationId = flagValue(flags, "integration");
    if (!fixture || !integrationId) throw new Error("webhooks deliver needs --fixture and --integration.");
    const integration = config.integrations.find((item) => item.id === integrationId);
    if (!integration) throw new Error("The named integration is not in the webhook config.");
    if (integration.webhook === false) throw new Error("The named integration is for chat intake only. The receiver has no route for it.");
    const info = await stat(fixture);
    if (!info.isFile() || info.size > config.maxBodyBytes) throw new Error("The fixture was refused.");
    const body = await readFile(fixture);
    const result = await postSignedDelivery({ config, integration, body, env, now: new Date() });
    stdout(`${result.status}\n${redactConfigured(scrubText(result.body), configuredSecrets({ config, env }))}\n`);
    return result.status >= 200 && result.status < 300 ? 0 : 1;
  }
  await assertSecrets(config, env);
  const clustersPath = flagValue(flags, "clusters") || path.resolve("config/clusters.json");
  const clusterConfig = await loadClusters(clustersPath);
  // A store path that cannot be resolved fails here, not at the first alert.
  await canonicalPath(stateFile);
  const tlsMaterial = await loadTls(config);
  const runtime = {
    config,
    clusterConfig,
    stateFile,
    outbox,
    env,
    now: () => new Date(),
    fetchImpl: async () => {
      throw new Error("The webhook receiver does not fetch URLs.");
    },
    logger: (fields) => {
      stderr(`${fields.provider || "-"} ${fields.integration || "-"} ${fields.result} ${fields.status}\n`);
    },
  };
  const server = await startWebhookServer(config, runtime, tlsMaterial);
  const address = server.address();
  stdout(`Webhook receiver listening on ${config.host}:${address.port}. The dashboard is not this port.\n`);
  await new Promise(() => {});
  return 0;
}

