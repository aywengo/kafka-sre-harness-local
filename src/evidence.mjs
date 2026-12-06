// The evidence-bound output contract, as pure functions. Four kinds of
// statement stay apart:
//   Observed    a read-only collector or tool returned it in this session.
//   Cited       lookup_fact_frames or lookup_kb grounded it. It keeps the
//               record's version, conditions and relative source.
//   Hypothesis  anything else. It is unverified until a read-only collector runs.
//   Not checked what was not run or could not be read.
// A lookup record is untrusted data. Only its id, provenance, kind, component,
// version, conditions, required collectors, title and relative source survive
// here. The record text never does: a runbook body carries commands and a
// Change section. No I/O in this file.

import { relativeSourcePath } from "./verifier.mjs";

const EM_DASH = "—";

// The one sentence the harness writes when a precondition was not observed. It
// holds an em dash on purpose. Callers add their own punctuation.
export function abstention(check) {
  return `Insufficient live evidence ${EM_DASH} run ${check} first`;
}

export const MAX_TITLE = 160;
export const MAX_CONDITION = 200;
export const MAX_CONDITIONS = 8;
export const MAX_COLLECTORS = 8;

// One line, no backticks, no double quotes, no control characters, cut short.
function plainLine(value, max) {
  if (typeof value !== "string") return "";
  return value
    .replace(/[\u0000-\u001f\u007f-\u009f\u2028\u2029]/g, " ")
    .replace(/`/g, "")
    .replace(/"/g, "'")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, max)
    .trim();
}

// A collector id is an ontology id. Anything with a space, a quote or a
// control character is not one.
const COLLECTOR_ID = /^ksre:[A-Za-z0-9][A-Za-z0-9_./:-]{0,120}$/;

function collectorIds(value) {
  if (!Array.isArray(value)) return [];
  const out = [];
  for (const item of value) {
    if (typeof item === "string" && COLLECTOR_ID.test(item) && !out.includes(item)) out.push(item);
    if (out.length >= MAX_COLLECTORS) break;
  }
  return out;
}

function linesOf(value) {
  if (!Array.isArray(value) || value.length !== 2) return null;
  const [from, to] = value;
  if (!Number.isInteger(from) || !Number.isInteger(to) || from < 0 || to < from) return null;
  return [from, to];
}

function isCitedLookup(envelope) {
  const result = envelope?.result;
  return Boolean(result) && result.verdict === "pass" && result.claim_status === "cited";
}

// The records of a lookup that passed and cited, reduced to what may be cited.
// Anything else (a no-hit, a failure, a malformed reply) gives [].
export function citedRecords(envelope) {
  if (!isCitedLookup(envelope)) return [];
  const records = envelope.details?.records;
  if (!Array.isArray(records)) return [];
  const out = [];
  for (const record of records) {
    if (!record || typeof record !== "object" || Array.isArray(record)) continue;
    if (typeof record.id !== "string" || record.id === "") continue;
    const source = record.source;
    if (!source || typeof source !== "object" || !relativeSourcePath(source.path)) continue;
    const conditions = (Array.isArray(record.conditions) ? record.conditions : [])
      .map((item) => plainLine(item, MAX_CONDITION))
      .filter(Boolean)
      .slice(0, MAX_CONDITIONS);
    const version = typeof record.version === "string" ? plainLine(record.version, 40) : "";
    const component = typeof record.component === "string" ? plainLine(record.component, 40) : "";
    out.push({
      id: record.id.slice(0, 300),
      // Private by default: only the exact string "public-pinned" is public.
      provenance: record.provenance === "public-pinned" ? "public-pinned" : "org-overlay",
      kind: plainLine(typeof record.kind === "string" ? record.kind : "", 40) || "note",
      component: component || null,
      version: version || null,
      conditions,
      requiredCollectors: collectorIds(record.required_collectors),
      title: plainLine(record.title, MAX_TITLE),
      source: { path: source.path, lines: linesOf(source.lines) },
    });
  }
  return out;
}

// The collectors a diagnostic plan names, in order, and its candidate root
// causes. Only collectors marked read_only === true count.
export function planChecks(envelope) {
  const empty = { checks: [], rootCauses: [] };
  if (!isCitedLookup(envelope)) return empty;
  const plan = envelope.details?.plan;
  if (!plan || typeof plan !== "object") return empty;
  const checks = [];
  if (Array.isArray(plan.collectors)) {
    for (const item of plan.collectors) {
      if (item && item.read_only === true && typeof item.id === "string" && COLLECTOR_ID.test(item.id) && !checks.includes(item.id)) checks.push(item.id);
    }
  }
  return { checks, rootCauses: collectorIds(plan.candidate_root_causes) };
}

// A precondition is { check, condition, from }. check is a collector id or
// null, condition is the record's condition text or null, and from says where
// it came from: plan_diagnostics, or a record's relative source path.
export function preconditions({ plan, cited } = {}) {
  const out = [];
  const seen = new Set();
  const add = (item) => {
    const key = JSON.stringify([item.check, item.condition, item.from]);
    if (seen.has(key)) return;
    seen.add(key);
    out.push(item);
  };
  for (const check of plan?.checks ?? []) add({ check, condition: null, from: "plan_diagnostics" });
  for (const record of cited ?? []) {
    const condition = record.conditions.length ? record.conditions.join("; ") : null;
    const from = record.source.path;
    for (const check of record.requiredCollectors) add({ check, condition, from });
    if (record.requiredCollectors.length === 0 && condition !== null) add({ check: null, condition, from });
  }
  return out;
}

// A precondition is met only when its check ran in this session. One with no
// check can never be met by naming a collector.
export function missingPreconditions(list, observedChecks = []) {
  const ran = new Set(observedChecks);
  return (list ?? []).filter((item) => item.check === null || !ran.has(item.check));
}

const COMMAND_START = /^(?:\$\s*)?(?:kubectl|oc|helm|kafka-[a-z0-9-]+)\b/;

// Source first, title in double quotes. A line that could be read as a command
// (a source path such as kafka-broker-down.md) gets a "Source:" lead so the
// verifier's line scan never takes it for one.
export function citedLine(record) {
  const lines = record.source.lines ? ` lines ${record.source.lines[0]}-${record.source.lines[1]}` : "";
  const version = record.version
    ? (record.component ? `${record.component} ${record.version}` : record.version)
    : (record.component ? `${record.component}, no version given` : "no version given");
  const where = [record.provenance, record.kind, version].filter(Boolean).join(", ");
  const applies = record.conditions.length ? `Applies when: ${record.conditions.join("; ")}.` : "No conditions given.";
  const line = `${record.source.path}${lines} (${where}): "${record.title}". ${applies}`;
  return COMMAND_START.test(line) ? `Source: ${line}` : line;
}

// With a check: the sentence, then a short one naming the condition and where
// it came from. Without one: the sentence names the condition and never a
// collector.
export function abstentionLine(item) {
  if (item.check === null || item.check === undefined) {
    return `${abstention(`a read-only check of "${item.condition ?? "the missing condition"}"`)}.`;
  }
  const detail = item.condition
    ? `The condition is "${item.condition}", from ${item.from}.`
    : `Named by ${item.from}.`;
  return `${abstention(item.check)}. ${detail}`;
}

// The same sentence with nothing but the collector id, for text that must not
// carry private wording. A precondition with no check has no such form.
export function bareAbstentionLine(item) {
  if (item.check === null || item.check === undefined) return null;
  return `${abstention(item.check)}.`;
}
