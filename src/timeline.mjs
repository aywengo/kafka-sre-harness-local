import { readdir } from "node:fs/promises";
import path from "node:path";
import { acceptId, CORRELATION_ID, ENV_NAME, INCIDENT_ID } from "./audit.mjs";
import { memoryPaths, noteId, outboundNoteText, parseAgentNotes, readActionsSince, readAgent, readJournal, readNoteEvents } from "./memory.mjs";
import { formatWarsaw } from "./time.mjs";

// A read-only view over local harness records. It does not read a cluster, call a
// model, or call the verifier. A missing file is an empty source.

const DURATIONS = Object.freeze({ "6h": 6 * 3_600_000, "24h": 24 * 3_600_000, "7d": 7 * 86_400_000 });
const ISO = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?(?:Z|[+-]\d{2}:\d{2})$/;
const EPOCH = "1970-01-01T00:00:00.000Z";

export const TIMELINE_USAGE = "journal timeline --incident <inc_id> | --since <6h|24h|7d|ISO> [--env <name>] [--until <ISO>] [--out] [--json]";

export function parseSince(value, now) {
  if (typeof value !== "string" || value === "") throw new Error("--since is 6h, 24h, 7d, or an ISO timestamp.");
  if (Object.prototype.hasOwnProperty.call(DURATIONS, value)) {
    const clock = now instanceof Date ? now : new Date(now);
    if (Number.isNaN(clock.getTime())) throw new Error("--now is not a time.");
    return { since: new Date(clock.getTime() - DURATIONS[value]), untilDefault: clock };
  }
  if (!ISO.test(value) || !Number.isFinite(Date.parse(value))) throw new Error("--since is 6h, 24h, 7d, or an ISO timestamp.");
  return { since: new Date(value), untilDefault: null };
}

export function parseUntil(value) {
  if (typeof value !== "string" || !ISO.test(value) || !Number.isFinite(Date.parse(value))) {
    throw new Error("--until is an ISO timestamp.");
  }
  return new Date(value);
}

export function timelineFileName({ incident = "", env = "", since = "", until = "" } = {}) {
  const parts = ["timeline"];
  if (incident) parts.push(incident);
  if (env) parts.push(env);
  if (since) parts.push(since);
  if (until) parts.push(until);
  const safe = parts.join("-").replace(/[^A-Za-z0-9._-]/g, "-").replace(/-+/g, "-").replace(/^-+|-+$/g, "") || "timeline";
  return `${safe.slice(0, 180)}.md`;
}

const oneLine = (text, max = 400) => {
  const flat = String(text ?? "").replace(/\s+/g, " ").trim();
  return flat.length > max ? `${flat.slice(0, max)}…` : flat;
};

function correlationOf(row) {
  return acceptId(row?.correlation_id, CORRELATION_ID);
}

function incidentOf(row) {
  return acceptId(row?.incident_id, INCIDENT_ID);
}

function timeOk(iso, since, until) {
  const t = Date.parse(iso);
  if (!Number.isFinite(t)) return false;
  if (since && t < since.getTime()) return false;
  if (until && t > until.getTime()) return false;
  return true;
}

function envOk(environment, env) {
  if (!env) return true;
  return String(environment ?? "") === env;
}

function auditEnvOk(row, env) {
  if (!env) return true;
  const names = typeof row?.environment === "string" ? row.environment.split(", ").filter(Boolean) : [];
  return names.includes(env);
}

function requestPrefix(hash) {
  const match = /^sha256:([0-9a-f]{64})$/.exec(hash ?? "");
  return match ? match[1].slice(0, 12) : "";
}

function joinOf(audit) {
  if (!audit) return null;
  return {
    gate: audit.gate?.action || "",
    verdict: audit.final_verdict || audit.verifier?.verdict || "",
    operator: audit.operator?.decision || "",
    req: requestPrefix(audit.request_hash),
  };
}

function clocks(iso) {
  const date = new Date(iso);
  const utc = date.toISOString();
  return { at: utc, warsaw: formatWarsaw(date), utc };
}

function countable(row) {
  return row && typeof row === "object" && row.kind !== "corrupt";
}

async function readAudit(dir) {
  if (!dir) return [];
  let names = [];
  try {
    names = await readdir(dir);
  } catch (error) {
    if (error?.code === "ENOENT") return [];
    throw error;
  }
  const rows = [];
  for (const name of names.filter((item) => /^\d{4}-\d{2}\.jsonl$/.test(item)).sort()) {
    for (const row of await readJournal(path.join(dir, name))) {
      if (countable(row) && typeof row.timestamp === "string") rows.push(row);
    }
  }
  return rows;
}

function latest(rows) {
  return rows.reduce((best, row) => {
    if (!best) return row;
    return Date.parse(row.timestamp) >= Date.parse(best.timestamp) ? row : best;
  }, null);
}

function namedEnvironment(value) {
  return typeof value === "string" && value.trim() !== "";
}

// One invocation stamps every environment with the same correlation id. An audit
// row with an environment joins only when that environment matches the filter
// and the action. An audit row with no environment may still join.
function auditMatchesAction(audit, action, ctx) {
  if (!namedEnvironment(audit?.environment)) return true;
  if (ctx.env && !auditEnvOk(audit, ctx.env)) return false;
  if (namedEnvironment(action?.environment) && !auditEnvOk(audit, action.environment)) return false;
  return true;
}

function actionIncluded(row, ctx, linked) {
  if (!envOk(row.environment, ctx.env)) return false;
  if (!timeOk(row.at, ctx.since, ctx.until)) return false;
  if (!ctx.incident) return true;
  const incident = incidentOf(row);
  if (incident === ctx.incident) return true;
  // A different incident id is another incident. A v0.1.0 row has neither id.
  // Only an audit that matches this action's environment can bring it in.
  if (incident || !correlationOf(row)) return false;
  return linked.some((audit) => incidentOf(audit) === ctx.incident);
}

function decisionIncluded(row, ctx) {
  if (!envOk(row.environment, ctx.env)) return false;
  if (!timeOk(row.at, ctx.since, ctx.until)) return false;
  if (!ctx.incident) return true;
  if (incidentOf(row) === ctx.incident) return true;
  return Array.isArray(row.links) && row.links.some((link) => link === ctx.incident);
}

// Acknowledgements and notes have no incident id. They stay in a time window
// and stay out of an incident join, the same way a v0.1.0 action does.
function plainIncluded(row, ctx) {
  if (ctx.incident) return false;
  if (!envOk(row.environment, ctx.env)) return false;
  return timeOk(row.at, ctx.since, ctx.until);
}

function actionLabel(row) {
  if (row.outcome === "cleared") return "cleared";
  return typeof row.kind === "string" && row.kind ? row.kind : "action";
}

/**
 * Chronological entries from actions, audit, decisions, acknowledgements, and notes.
 * `since` and `until` are Dates or null. The window is inclusive. An invalid
 * incident id throws and is not copied into an entry.
 */
export async function buildTimeline({ memoryPath, auditDir, incident = null, env = "", since = null, until = null } = {}) {
  if (incident !== null && incident !== undefined && incident !== "") {
    if (acceptId(incident, INCIDENT_ID) !== incident) throw new Error("--incident is not a valid incident id.");
  } else {
    incident = null;
  }
  if (env) {
    if (acceptId(env, ENV_NAME) !== env) throw new Error("--env is an environment name.");
  }
  const ctx = { incident, env: env || "", since, until };
  const paths = memoryPaths(memoryPath);
  const sinceIso = since ? since.toISOString() : EPOCH;
  const [actions, audits, decisions, acks, notes, noteEvents] = await Promise.all([
    readActionsSince(memoryPath, sinceIso).catch((error) => (error?.code === "ENOENT" ? [] : Promise.reject(error))),
    readAudit(auditDir),
    readJournal(paths.decisions),
    readJournal(paths.acks),
    readAgent(paths.agent).then(parseAgentNotes),
    readNoteEvents(memoryPath),
  ]);

  const auditsByCorrelation = new Map();
  for (const row of audits) {
    const id = correlationOf(row);
    if (!id) continue;
    if (!auditsByCorrelation.has(id)) auditsByCorrelation.set(id, []);
    auditsByCorrelation.get(id).push(row);
  }

  const entries = [];
  let seq = 0;
  const push = (at, partial) => {
    const when = clocks(at);
    entries.push({ seq: seq++, ...partial, ...when });
  };
  const consumed = new Set();

  for (const row of actions.filter(countable)) {
    const correlation = correlationOf(row);
    const sameId = correlation ? (auditsByCorrelation.get(correlation) ?? []) : [];
    const linked = sameId.filter((audit) => auditMatchesAction(audit, row, ctx));
    if (!actionIncluded(row, ctx, linked)) continue;
    for (const audit of linked) consumed.add(audit);
    const picked = latest(linked);
    push(row.at, {
      source: "action",
      label: actionLabel(row),
      environment: row.environment || "",
      summary: oneLine(row.summary) || actionLabel(row),
      incident_id: incidentOf(row),
      correlation_id: correlation,
      join: joinOf(picked),
    });
  }

  for (const row of audits) {
    if (consumed.has(row)) continue;
    if (!ctx.incident || incidentOf(row) !== ctx.incident) continue;
    if (!auditEnvOk(row, ctx.env)) continue;
    if (!timeOk(row.timestamp, ctx.since, ctx.until)) continue;
    const join = joinOf(row);
    push(row.timestamp, {
      source: "audit",
      label: join.gate || "audit",
      environment: typeof row.environment === "string" ? row.environment : "",
      summary: oneLine(row.event || row.tool || "audit"),
      incident_id: incidentOf(row),
      correlation_id: correlationOf(row),
      join,
    });
  }

  for (const row of decisions.filter(countable)) {
    if (!decisionIncluded(row, ctx)) continue;
    const id = typeof row.id === "string" ? row.id : "";
    push(row.at, {
      source: "decision",
      label: "decision",
      environment: row.environment || "",
      summary: oneLine([id, row.title, row.decision].filter(Boolean).join(": ")),
      incident_id: incidentOf(row),
      correlation_id: null,
      join: null,
    });
  }

  for (const row of acks.filter(countable)) {
    if (!plainIncluded(row, ctx)) continue;
    const label = row.action === "unack" ? "unack" : "ack";
    push(row.at, {
      source: "ack",
      label,
      environment: row.environment || "",
      summary: oneLine(`${label} ${row.label || row.key || ""}${row.reason ? `: ${row.reason}` : ""}`),
      incident_id: null,
      correlation_id: null,
      join: null,
    });
  }

  const notesById = new Map(notes.map((note) => [noteId(note), note]));
  for (const note of notes) {
    if (!plainIncluded(note, ctx)) continue;
    push(note.at, {
      source: "note",
      label: "note",
      environment: note.environment || "",
      summary: oneLine(outboundNoteText(note)),
      incident_id: null,
      correlation_id: null,
      join: null,
    });
  }
  for (const event of noteEvents.filter(countable)) {
    const note = notesById.get(event.id);
    const environment = note?.environment || "";
    if (!plainIncluded({ ...event, environment }, ctx)) continue;
    push(event.at, {
      source: "note",
      label: event.action || "note",
      environment,
      summary: oneLine(`${event.action || "note"}: ${note ? outboundNoteText(note) : event.id || ""}`),
      incident_id: null,
      correlation_id: null,
      join: null,
    });
  }

  entries.sort((left, right) => Date.parse(left.at) - Date.parse(right.at) || left.seq - right.seq);
  const published = entries.map(({ seq: _seq, ...entry }) => entry);
  const counts = {
    actions: published.filter((entry) => entry.source === "action").length,
    audit: published.filter((entry) => entry.source === "audit").length,
    decisions: published.filter((entry) => entry.source === "decision").length,
    acks: published.filter((entry) => entry.source === "ack").length,
    notes: published.filter((entry) => entry.source === "note").length,
  };
  return { entries: published, counts };
}

function countWord(n, singular) {
  return `${n} ${singular}${n === 1 ? "" : "s"}`;
}

function renderEntry(entry) {
  const join = entry.join
    ? ` [gate=${entry.join.gate} verdict=${entry.join.verdict} operator=${entry.join.operator} req=${entry.join.req}]`
    : "";
  return `- ${entry.warsaw} | ${entry.utc} | ${entry.label} | ${entry.environment || "-"} | ${entry.summary}${join}`;
}

export function renderTimeline({ entries, counts }) {
  const line = [
    countWord(counts.actions, "action"),
    countWord(counts.audit, "audit row"),
    countWord(counts.decisions, "decision"),
    countWord(counts.acks, "acknowledgement"),
    countWord(counts.notes, "note"),
  ].join(", ");
  return [
    "# Journal timeline",
    "",
    "Historical harness records, not live cluster state. Times are Europe/Warsaw and UTC.",
    "",
    `${line}.`,
    "",
    ...entries.map(renderEntry),
    "",
  ].join("\n");
}

export function timelineJson(result, out = "") {
  const body = {
    historical: true,
    notice: "Historical harness records, not live cluster state. Times are Europe/Warsaw and UTC.",
    counts: result.counts,
    entries: result.entries,
  };
  if (out) body.out = out;
  return `${JSON.stringify(body, null, 2)}\n`;
}
