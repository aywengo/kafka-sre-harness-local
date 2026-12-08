import { randomUUID } from "node:crypto";
import { mkdir, readdir, readFile, rename, unlink, writeFile } from "node:fs/promises";
import path from "node:path";
import { acceptId, CORRELATION_ID, ENV_NAME, INCIDENT_ID } from "./audit.mjs";
import { readJournal, withMemoryLock } from "./memory.mjs";
import { holdsCredentialFlag, scrubText } from "./scrub.mjs";
import { looksOpaque } from "./verifier-repair.mjs";
import { holdsCredential } from "./verifier.mjs";

// One human-confirmed episode, as JSON and Markdown in the UTC month of `at`.
// The id is the operator's. This module never invents one. A text value is kept
// only when scrubText leaves it unchanged, so a secret is rejected whole and is
// never stored as a shortened prefix.

const ISO = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?(?:Z|[+-]\d{2}:\d{2})$/;
const MONTH = /^\d{4}-\d{2}$/;
const DECISION_ID = /^DEC-\d{4}-\d{3,}$/;
const PEM_HEADER = /-----BEGIN /;
const MARKER = /SYNTHETIC-SECRET-MARKER/i;

const LIMITS = {
  finding_keys: { maxItems: 16, maxChars: 200 },
  resources: { maxItems: 16, maxChars: 200 },
  symptoms: { maxItems: 8, maxChars: 200 },
  ruled_out: { maxItems: 16, maxChars: 200 },
  decision_ids: { maxItems: 8, maxChars: 32 },
  gitops_refs: { maxItems: 8, maxChars: 200 },
  verified_checks: { maxItems: 16, maxChars: 200 },
  correlation_ids: { maxItems: 16, maxChars: 40 },
};

function rejected(label) {
  throw new Error(`${label} was rejected.`);
}

// Trimmed text, kept only when it is short and the scrubber would not change it.
function unsafeText(text) {
  return scrubText(text) !== text || PEM_HEADER.test(text) || MARKER.test(text) || looksOpaque(text)
    || holdsCredential(text) || holdsCredentialFlag(text);
}

function suppliedText(value, label, max) {
  if (typeof value !== "string") rejected(label);
  if (/[\r\n]/.test(value)) rejected(label);
  const text = value.trim();
  if (!text) throw new Error(`${label} is empty.`);
  if (text.length > max) rejected(label);
  if (unsafeText(text)) rejected(label);
  return text;
}

function optionalText(value, label, max) {
  if (value == null || value === "") return "";
  return suppliedText(value, label, max);
}

function requireTime(value, label) {
  if (typeof value !== "string" || !ISO.test(value) || !Number.isFinite(Date.parse(value))) {
    throw new Error(`${label} is an ISO timestamp.`);
  }
  return new Date(value).toISOString();
}

function optionalTime(value, label) {
  if (value == null || value === "") return "";
  return requireTime(value, label);
}

function requireId(value) {
  if (typeof value !== "string" || acceptId(value, INCIDENT_ID) !== value) rejected("Incident id");
  return value;
}

function requireEnv(value) {
  if (typeof value !== "string" || acceptId(value, ENV_NAME) !== value) rejected("Environment");
  return value;
}

function requireCorrelation(value) {
  if (typeof value !== "string" || acceptId(value, CORRELATION_ID) !== value) rejected("Correlation id");
  return value;
}

function requireDecisionId(value) {
  const text = suppliedText(value, "Decision id", LIMITS.decision_ids.maxChars);
  if (!DECISION_ID.test(text)) rejected("Decision id");
  return text;
}

function asList(value) {
  if (value == null || value === "") return [];
  return Array.isArray(value) ? value : [value];
}

function suppliedList(value, label, spec, item) {
  const list = asList(value);
  if (list.length > spec.maxItems) throw new Error(`${label} has more than ${spec.maxItems} items.`);
  const out = [];
  for (const entry of list) {
    const text = item(entry, spec.maxChars);
    if (!out.includes(text)) out.push(text);
  }
  return out;
}

function clock(now) {
  return now instanceof Date && Number.isFinite(now.getTime()) ? now : new Date();
}

function buildEpisode(fields, now) {
  const at = fields.at == null || fields.at === "" ? clock(now).toISOString() : requireTime(fields.at, "at");
  const started_at = optionalTime(fields.started_at, "started_at");
  const resolved_at = optionalTime(fields.resolved_at, "resolved_at");
  if (started_at && resolved_at && Date.parse(resolved_at) < Date.parse(started_at)) {
    throw new Error("resolved_at is before started_at.");
  }
  return {
    id: requireId(fields.id),
    at,
    environment: requireEnv(fields.environment),
    cluster: optionalText(fields.cluster, "Cluster", 200),
    started_at,
    resolved_at,
    finding_keys: suppliedList(fields.finding_keys, "Finding keys", LIMITS.finding_keys, (entry, max) => suppliedText(entry, "Finding key", max)),
    resources: suppliedList(fields.resources, "Resources", LIMITS.resources, (entry, max) => suppliedText(entry, "Resource", max)),
    symptoms: suppliedList(fields.symptoms, "Symptoms", LIMITS.symptoms, (entry, max) => suppliedText(entry, "Symptom", max)),
    root_cause: suppliedText(fields.root_cause, "Root cause", 400),
    ruled_out: suppliedList(fields.ruled_out, "Ruled out", LIMITS.ruled_out, (entry, max) => suppliedText(entry, "Ruled out", max)),
    decision_ids: suppliedList(fields.decision_ids, "Decision ids", LIMITS.decision_ids, (entry) => requireDecisionId(entry)),
    gitops_refs: suppliedList(fields.gitops_refs, "GitOps refs", LIMITS.gitops_refs, (entry, max) => suppliedText(entry, "GitOps ref", max)),
    verified_checks: suppliedList(fields.verified_checks, "Verified checks", LIMITS.verified_checks, (entry, max) => suppliedText(entry, "Verified check", max)),
    correlation_ids: suppliedList(fields.correlation_ids, "Correlation ids", LIMITS.correlation_ids, (entry) => requireCorrelation(entry)),
  };
}

// A value copied from an action row. Invalid text is left out. It is not truncated.
function timelineText(value, max) {
  if (typeof value !== "string" || /[\r\n]/.test(value)) return "";
  const text = value.trim();
  if (!text || text.length > max) return "";
  if (unsafeText(text)) return "";
  return text;
}

function targetLabel(target) {
  if (!target || typeof target !== "object" || Array.isArray(target)) return "";
  return timelineText(target.resource, LIMITS.resources.maxChars);
}

function appendUnique(list, value, spec, label) {
  if (!value || list.includes(value)) return;
  if (list.length >= spec.maxItems) throw new Error(`${label} has more than ${spec.maxItems} items.`);
  list.push(value);
}

// Action rows for this incident only. Summaries are not read. Audit files are not read.
async function timelineFacts(dir, id, environment) {
  const root = path.join(dir, "actions");
  let names = [];
  try {
    names = await readdir(root);
  } catch (error) {
    if (error.code === "ENOENT") return { correlation_ids: [], resources: [] };
    throw error;
  }
  const correlationIds = [];
  const resources = [];
  for (const name of names.filter((item) => MONTH.test(item)).sort()) {
    const rows = await readJournal(path.join(root, name, "log.jsonl"));
    for (const row of rows) {
      if (acceptId(row?.incident_id, INCIDENT_ID) !== id) continue;
      if (String(row?.environment ?? "") !== environment) continue;
      const correlation = acceptId(row?.correlation_id, CORRELATION_ID);
      if (correlation && !correlationIds.includes(correlation)) correlationIds.push(correlation);
      const label = targetLabel(row?.target);
      if (label && !resources.includes(label)) resources.push(label);
    }
  }
  return { correlation_ids: correlationIds, resources };
}

function applyFacts(episode, facts) {
  for (const id of facts.correlation_ids) appendUnique(episode.correlation_ids, id, LIMITS.correlation_ids, "Correlation ids");
  for (const label of facts.resources) appendUnique(episode.resources, label, LIMITS.resources, "Resources");
  return episode;
}

function contained(parent, child) {
  const rel = path.relative(parent, child);
  return rel !== "" && !rel.startsWith("..") && !path.isAbsolute(rel);
}

function episodePaths(dir, episode) {
  const month = episode.at.slice(0, 7);
  if (!MONTH.test(month)) throw new Error("at is an ISO timestamp.");
  const root = path.resolve(dir, "incidents");
  const folder = path.resolve(root, month);
  const jsonPath = path.resolve(folder, `${episode.id}.json`);
  const mdPath = path.resolve(folder, `${episode.id}.md`);
  if (!contained(root, folder) || !contained(folder, jsonPath) || !contained(folder, mdPath)) rejected("Incident id");
  return { month, folder, jsonPath, mdPath };
}

function bulletBlock(title, items) {
  const lines = [`## ${title}`, ""];
  if (!items.length) lines.push("- (none)");
  else for (const item of items) lines.push(`- ${item}`);
  lines.push("");
  return lines;
}

export function renderEpisode(episode) {
  const lines = [
    `# ${episode.id}`,
    "",
    `- at: ${episode.at}`,
    `- environment: ${episode.environment}`,
    `- cluster: ${episode.cluster || "(none)"}`,
    `- started_at: ${episode.started_at || "(none)"}`,
    `- resolved_at: ${episode.resolved_at || "(none)"}`,
    "",
    "## root_cause",
    "",
    episode.root_cause,
    "",
    ...bulletBlock("finding_keys", episode.finding_keys),
    ...bulletBlock("resources", episode.resources),
    ...bulletBlock("symptoms", episode.symptoms),
    ...bulletBlock("ruled_out", episode.ruled_out),
    ...bulletBlock("decision_ids", episode.decision_ids),
    ...bulletBlock("gitops_refs", episode.gitops_refs),
    ...bulletBlock("verified_checks", episode.verified_checks),
    ...bulletBlock("correlation_ids", episode.correlation_ids),
  ];
  return `${lines.join("\n")}\n`;
}

async function readMaybe(file) {
  try {
    return await readFile(file, "utf8");
  } catch (error) {
    if (error.code === "ENOENT") return null;
    throw error;
  }
}

async function restoreFile(file, previous) {
  if (previous == null) {
    await unlink(file).catch((error) => {
      if (error.code !== "ENOENT") throw error;
    });
    return;
  }
  await writeFile(file, previous, "utf8");
}

// Both names land together. A failure removes a new file and puts an old one back.
async function publishEpisode(paths, episode, options) {
  await mkdir(paths.folder, { recursive: true });
  const jsonText = `${JSON.stringify(episode, null, 2)}\n`;
  const mdText = renderEpisode(episode);
  const stamp = `${process.pid}.${randomUUID()}`;
  const jsonTmp = path.join(paths.folder, `.${episode.id}.${stamp}.json.tmp`);
  const mdTmp = path.join(paths.folder, `.${episode.id}.${stamp}.md.tmp`);
  const previousJson = await readMaybe(paths.jsonPath);
  const previousMd = await readMaybe(paths.mdPath);
  let jsonMoved = false;
  try {
    await writeFile(jsonTmp, jsonText, "utf8");
    await writeFile(mdTmp, mdText, "utf8");
    await rename(jsonTmp, paths.jsonPath);
    jsonMoved = true;
    if (options.writeFault === "after-json") throw new Error("incident write failed");
    await rename(mdTmp, paths.mdPath);
  } catch (error) {
    await unlink(jsonTmp).catch(() => {});
    await unlink(mdTmp).catch(() => {});
    if (jsonMoved) await restoreFile(paths.jsonPath, previousJson);
    await restoreFile(paths.mdPath, previousMd);
    throw error;
  }
}

async function removeOtherCopies(dir, id, month) {
  const root = path.join(dir, "incidents");
  let months = [];
  try {
    months = await readdir(root, { withFileTypes: true });
  } catch (error) {
    if (error.code === "ENOENT") return;
    throw error;
  }
  for (const entry of months) {
    if (!entry.isDirectory() || entry.name === month || !MONTH.test(entry.name)) continue;
    for (const ext of [".json", ".md"]) {
      await unlink(path.join(root, entry.name, `${id}${ext}`)).catch((error) => {
        if (error.code !== "ENOENT") throw error;
      });
    }
  }
}

export async function recordIncident(dir, fields, options = {}) {
  const root = path.resolve(dir);
  const draft = buildEpisode(fields ?? {}, options.now);
  return withMemoryLock(root, "memory:incident", async () => {
    const episode = options.fromTimeline ? applyFacts(draft, await timelineFacts(root, draft.id, draft.environment)) : draft;
    const paths = episodePaths(root, episode);
    if (options.afterCheck) await options.afterCheck(episode);
    await publishEpisode(paths, episode, options);
    await removeOtherCopies(root, episode.id, paths.month);
    return episode;
  });
}

function stringList(value) {
  if (!Array.isArray(value)) return [];
  return value.filter((item) => typeof item === "string");
}

function coerceEpisode(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  if (acceptId(value.id, INCIDENT_ID) !== value.id) return null;
  if (acceptId(value.environment, ENV_NAME) !== value.environment) return null;
  if (typeof value.at !== "string" || typeof value.root_cause !== "string") return null;
  return {
    id: value.id,
    at: value.at,
    environment: value.environment,
    cluster: typeof value.cluster === "string" ? value.cluster : "",
    started_at: typeof value.started_at === "string" ? value.started_at : "",
    resolved_at: typeof value.resolved_at === "string" ? value.resolved_at : "",
    finding_keys: stringList(value.finding_keys),
    resources: stringList(value.resources),
    symptoms: stringList(value.symptoms),
    root_cause: value.root_cause,
    ruled_out: stringList(value.ruled_out),
    decision_ids: stringList(value.decision_ids),
    gitops_refs: stringList(value.gitops_refs),
    verified_checks: stringList(value.verified_checks),
    correlation_ids: stringList(value.correlation_ids),
  };
}

export async function listIncidents(dir, { environment } = {}) {
  const root = path.join(path.resolve(dir), "incidents");
  let months = [];
  try {
    months = await readdir(root, { withFileTypes: true });
  } catch (error) {
    if (error.code === "ENOENT") return [];
    throw error;
  }
  const episodes = [];
  for (const month of months) {
    if (!month.isDirectory() || !MONTH.test(month.name) || month.name.startsWith(".")) continue;
    const folder = path.join(root, month.name);
    const names = await readdir(folder, { withFileTypes: true });
    for (const entry of names) {
      if (!entry.isFile() || !entry.name.endsWith(".json") || entry.name.startsWith(".") || entry.name.includes(".tmp")) continue;
      let parsed;
      try {
        parsed = JSON.parse(await readFile(path.join(folder, entry.name), "utf8"));
      } catch {
        continue;
      }
      const episode = coerceEpisode(parsed);
      if (!episode || `${episode.id}.json` !== entry.name) continue;
      episodes.push(episode);
    }
  }
  if (environment == null || environment === "") return episodes;
  return episodes.filter((episode) => episode.environment === environment);
}

// findingKey is resource|kind|cause. The kind segment is the middle field.
export function findingKeyKind(key) {
  const parts = String(key ?? "").split("|");
  if (parts.length < 3) return "";
  return parts[1];
}

function exactOverlap(stored, query) {
  const wanted = new Set((query ?? []).filter((item) => typeof item === "string" && item !== ""));
  let count = 0;
  for (const item of new Set((stored ?? []).filter((entry) => typeof entry === "string"))) {
    if (wanted.has(item)) count += 1;
  }
  return count;
}

function sharesKind(storedKeys, queryKeys) {
  for (const queryKey of queryKeys ?? []) {
    const kind = findingKeyKind(queryKey);
    if (!kind) continue;
    for (const stored of storedKeys ?? []) {
      if (stored === queryKey) continue;
      if (findingKeyKind(stored) === kind) return true;
    }
  }
  return false;
}

export function scoreIncident(episode, { findingKeys = [], resources = [] } = {}) {
  let score = exactOverlap(episode.finding_keys, findingKeys) * 10;
  score += exactOverlap(episode.resources, resources) * 4;
  if (sharesKind(episode.finding_keys, findingKeys)) score += 1;
  return score;
}

function compareRank(left, right) {
  if (right.score !== left.score) return right.score - left.score;
  const resolved = String(right.resolved_at ?? "").localeCompare(String(left.resolved_at ?? ""));
  if (resolved !== 0) return resolved;
  return String(left.id).localeCompare(String(right.id));
}

function normalizeLimit(limit) {
  if (limit === undefined) return 3;
  if (!Number.isInteger(limit) || limit < 1 || limit > 10000) throw new Error("limit is a whole number from 1 to 10000.");
  return limit;
}

export async function matchPastIncidents(dir, { environment, findingKeys = [], resources = [], limit } = {}) {
  if (typeof environment !== "string" || environment === "") return [];
  const cap = normalizeLimit(limit);
  const ranked = [];
  for (const episode of await listIncidents(dir, { environment })) {
    const score = scoreIncident(episode, { findingKeys, resources });
    if (score > 0) ranked.push({ ...episode, score });
  }
  ranked.sort(compareRank);
  return ranked.slice(0, cap);
}

function oneLine(value) {
  return String(value ?? "").replace(/[\r\n]+/g, " ");
}

export function pastIncidentSection(rows) {
  if (!rows?.length) return [];
  const lines = [
    "## Past incidents (historical — verify live)",
    "",
    "Historical context from an earlier episode. Verify it with a live read. It is not the live root cause.",
    "",
  ];
  for (const row of rows) {
    const resolved = row.resolved_at ? ` resolved ${oneLine(row.resolved_at)}` : "";
    lines.push(`- ${oneLine(row.id)} [${oneLine(row.environment)}]${resolved}: ${oneLine(row.root_cause)}`);
  }
  lines.push("");
  return lines;
}

export function formatIncidentList(rows, { scored = false } = {}) {
  if (!rows.length) return "## Incidents\n\n(none)\n";
  const lines = ["## Incidents", ""];
  for (const row of rows) {
    const score = scored ? ` score ${row.score}` : "";
    const resolved = row.resolved_at ? ` resolved ${oneLine(row.resolved_at)}` : "";
    lines.push(`- ${oneLine(row.id)} ${oneLine(row.environment)}${score}${resolved}: ${oneLine(row.root_cause)}`);
  }
  lines.push("");
  return lines.join("\n");
}

function compareListed(left, right) {
  const resolved = String(right.resolved_at ?? "").localeCompare(String(left.resolved_at ?? ""));
  if (resolved !== 0) return resolved;
  return String(left.id).localeCompare(String(right.id));
}

export async function listIncidentQuery(dir, { environment, findingKeys = [], resources = [] } = {}) {
  if (findingKeys.length || resources.length) {
    const matched = await matchPastIncidents(dir, {
      environment,
      findingKeys,
      resources,
      limit: 10000,
    });
    return { rows: matched, scored: true };
  }
  const rows = await listIncidents(dir, { environment });
  rows.sort(compareListed);
  return { rows, scored: false };
}
