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

import {
  APPROVAL_REQUIRED_CODE,
  MISSING_PRECONDITION_CODE,
  PRECONDITION_FAILED_CODE,
  evidenceOutcome,
  relativeSourcePath,
} from "./verifier.mjs";

const EM_DASH = "—";

// The one sentence the harness writes when a precondition was not observed. It
// holds an em dash on purpose. Callers add their own punctuation.
export function abstention(check) {
  return `Insufficient live evidence ${EM_DASH} run ${check} first`;
}

// The service allows 16 conditions and 16 collectors for a record.
export const MAX_TITLE = 300;
export const MAX_CONDITION = 600;
export const MAX_CONDITIONS = 16;
export const MAX_COLLECTORS = 16;
export const CUT_MARK = " [cut]";

function oneLine(value) {
  return value
    .replace(/[\u0000-\u001f\u007f-\u009f\u2028\u2029]/g, " ")
    .replace(/`/g, "")
    .replace(/"/g, "'")
    .replace(/\s+/g, " ")
    .trim();
}

// One line, no backticks, no double quotes, no control characters, cut short.
function plainLine(value, max) {
  if (typeof value !== "string") return "";
  return oneLine(value).slice(0, max).trim();
}

// Like plainLine, but a line over the cap ends with " [cut]" so the cut shows.
function conditionLine(value) {
  if (typeof value !== "string") return { text: "", cut: false };
  const line = oneLine(value);
  // By code points, so a surrogate pair is never split.
  const points = Array.from(line);
  if (points.length <= MAX_CONDITION) return { text: line, cut: false };
  return { text: `${points.slice(0, MAX_CONDITION - CUT_MARK.length).join("").trim()}${CUT_MARK}`, cut: true };
}

// A collector id is an ontology id. Anything with a space, a quote or a
// control character is not one.
const COLLECTOR_ID = /^ksre:[A-Za-z0-9][A-Za-z0-9_./:-]{0,120}$/;

// { ids, cut }: cut is true when an id was left out because the list was over
// the cap or because an entry is not an id.
function collectorIds(value) {
  if (!Array.isArray(value)) return { ids: [], cut: false };
  const ids = [];
  let cut = false;
  for (const item of value) {
    if (typeof item !== "string" || !COLLECTOR_ID.test(item)) {
      cut = true;
      continue;
    }
    if (ids.includes(item)) continue;
    if (ids.length >= MAX_COLLECTORS) {
      cut = true;
      continue;
    }
    ids.push(item);
  }
  return { ids, cut };
}

// A path component a report may print: no space, quote, backtick or leading dot.
const SOURCE_PART = /^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$/;

function citableSource(path) {
  return Boolean(relativeSourcePath(path)) && path.split("/").every((part) => SOURCE_PART.test(part));
}

// Only a record the harness can show to be public is public. The provenance a
// reply reports is not trusted: an overlay id or a path under runbooks/ or
// skills/ is private whatever the reply says.
function isPublic(record, sourcePath) {
  return record.provenance === "public-pinned"
    && !record.id.startsWith("overlay:")
    && !sourcePath.startsWith("runbooks/")
    && !sourcePath.startsWith("skills/");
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
// A record whose source cannot be cited is dropped and counted in
// stats.badSource, so the caller can say so. A record that held more than the
// report shows carries heldMore: true.
export function citedRecords(envelope, stats = { badSource: 0 }) {
  if (!isCitedLookup(envelope)) return [];
  const records = envelope.details?.records;
  if (!Array.isArray(records)) return [];
  const out = [];
  for (const record of records) {
    if (!record || typeof record !== "object" || Array.isArray(record)) continue;
    if (typeof record.id !== "string" || record.id === "") continue;
    const source = record.source;
    if (!source || typeof source !== "object" || !relativeSourcePath(source.path)) continue;
    if (!citableSource(source.path)) {
      stats.badSource += 1;
      continue;
    }
    let heldMore = false;
    const lines = (Array.isArray(record.conditions) ? record.conditions : []).map(conditionLine).filter((item) => item.text);
    if (lines.some((item) => item.cut) || lines.length > MAX_CONDITIONS) heldMore = true;
    const conditions = lines.slice(0, MAX_CONDITIONS).map((item) => item.text);
    const collectors = collectorIds(record.required_collectors);
    if (collectors.cut) heldMore = true;
    const version = typeof record.version === "string" ? plainLine(record.version, 40) : "";
    const component = typeof record.component === "string" ? plainLine(record.component, 40) : "";
    out.push({
      id: record.id.slice(0, 300),
      provenance: isPublic(record, source.path) ? "public-pinned" : "org-overlay",
      kind: plainLine(typeof record.kind === "string" ? record.kind : "", 40) || "note",
      component: component || null,
      version: version || null,
      conditions,
      requiredCollectors: collectors.ids,
      title: plainLine(record.title, MAX_TITLE),
      source: { path: source.path, lines: linesOf(source.lines) },
      ...(heldMore ? { heldMore: true } : {}),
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
  return { checks, rootCauses: collectorIds(plan.candidate_root_causes).ids };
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

// The abstention sentence for a precondition, with no closing period. With no
// check it points at the record's source and never repeats the condition text,
// which is untrusted and stays on the Cited line.
export function abstentionSentence(item) {
  if (item.check === null || item.check === undefined) {
    return abstention(`a read-only check of the condition in ${item.from}`);
  }
  return abstention(item.check);
}

// With a check: the sentence, then a short one naming the condition and where
// it came from. Without one: the sentence names the source path only.
export function abstentionLine(item) {
  if (item.check === null || item.check === undefined) return `${abstentionSentence(item)}.`;
  const detail = item.condition
    ? `The condition is "${item.condition}", from ${item.from}.`
    : `Named by ${item.from}.`;
  return `${abstentionSentence(item)}. ${detail}`;
}

// ---- what a check_action answer says about preconditions ------------------------------------------------
// Ontology 0.4.0 tells apart a precondition that was evaluated and failed
// (precondition-failed, claim observed), a check that could not be made
// (missing-precondition, claim unverified), both at once (the aggregate claim
// is unverified), and an outstanding human approval after every deterministic
// precondition passed (approval-required, verdict escalate, claim observed).
// The abstention sentence is written only for evidence that is missing. An
// observed failure is an Observed statement, and nobody is told to run a check
// that already ran.

const SHOWN_ID = /^(?:ksre:[A-Za-z0-9][A-Za-z0-9_./:-]{0,120}|verifier:rule\/[a-z0-9][a-z0-9-]{0,80})$/;

const EVIDENCE_RULES = new Set(["verifier:rule/missing-evidence", "verifier:rule/stale-evidence", "verifier:rule/missing-precondition"]);

function shownId(value) {
  return typeof value === "string" && SHOWN_ID.test(value) ? value : null;
}

// Each violation as { code, rule }, in the verifier's order, so a mixed result
// keeps which rule belongs to which code. An id that is not one is null.
function violationPairs(envelope) {
  const violations = Array.isArray(envelope?.result?.violations) ? envelope.result.violations : [];
  return violations
    .filter((item) => item && typeof item === "object" && !Array.isArray(item))
    .map((item) => ({ code: shownId(item.code), rule: shownId(item.rule) }));
}

function pairText(pair) {
  return [pair.code, pair.rule].filter(Boolean).join(", ") || "no id given";
}

// The precondition outcome of one check_action envelope, or null when the
// envelope is not such an outcome (a pass, a fail-closed reply, another
// violation). Returns { outcome, claimStatus, verdict, violations, observed,
// missing, missingCollectors, staleCollectors }: observed and missing are the
// violations of each kind, and the collectors are the read-only checks the
// service named as not supplied or stale.
export function preconditionOutcome(envelope) {
  const result = envelope?.result;
  if (!result || typeof result !== "object" || envelope.tool !== "check_action") return null;
  const summary = {
    verdict: result.verdict ?? null,
    claimStatus: result.claim_status ?? null,
    codes: Array.isArray(result.violations) ? result.violations.map((item) => item?.code) : [],
    failureMode: result.failure_mode ?? null,
  };
  let outcome = evidenceOutcome(summary, envelope);
  const pairs = violationPairs(envelope);
  if (outcome === "other") {
    // Only the rules that say evidence was not supplied, is stale or could not
    // be evaluated. A malformed request or an unregistered resource carries the
    // same code, and no read-only check would settle either.
    const onlyMissing = pairs.length > 0 && pairs.every((pair) => pair.code === MISSING_PRECONDITION_CODE && EVIDENCE_RULES.has(pair.rule));
    if (!onlyMissing || summary.failureMode || summary.claimStatus !== "unverified" || summary.verdict === "pass") return null;
    outcome = "missing";
  }
  const details = envelope.details && typeof envelope.details === "object" && !Array.isArray(envelope.details) ? envelope.details : {};
  return {
    outcome,
    verdict: summary.verdict,
    claimStatus: summary.claimStatus,
    violations: pairs,
    observed: pairs.filter((pair) => pair.code === PRECONDITION_FAILED_CODE || pair.code === APPROVAL_REQUIRED_CODE),
    missing: pairs.filter((pair) => pair.code === MISSING_PRECONDITION_CODE),
    missingCollectors: collectorIds(details.missing_collectors).ids,
    staleCollectors: collectorIds(details.stale_collectors).ids,
  };
}

// The lines a reply writes for that outcome, each under its label. An observed
// failure and an outstanding approval are Observed. Missing evidence gets the
// abstention sentence, once for each collector the service named, or once for
// the rule when it named none. A mixed result writes both and says the
// aggregate claim status, which stays unverified. [] when there is no outcome.
export function preconditionLines(envelope) {
  const found = preconditionOutcome(envelope);
  if (!found) return [];
  const lines = [];
  if (found.outcome === "approval-required") {
    lines.push(`Observed: every deterministic precondition passed, and the action requires explicit human approval (${found.observed.map(pairText).join("; ")}). A person must approve it. Nothing is run automatically.`);
    return lines;
  }
  for (const pair of found.observed) {
    lines.push(`Observed: a precondition was evaluated from the supplied evidence and does not hold (${pairText(pair)}). No read-only check is missing for it.`);
  }
  const checks = [...found.missingCollectors, ...found.staleCollectors.filter((id) => !found.missingCollectors.includes(id))];
  for (const check of checks) {
    const why = found.staleCollectors.includes(check) && !found.missingCollectors.includes(check) ? "Its evidence is stale." : "Its evidence was not supplied.";
    lines.push(`Not checked: ${abstention(check)}. ${why}`);
  }
  if (checks.length === 0) {
    for (const pair of found.missing) {
      lines.push(`Not checked: ${abstention("the read-only check for the precondition the verifier could not evaluate")}. The verifier named no collector (${pairText(pair)}).`);
    }
  }
  if (found.outcome === "mixed") {
    lines.push("Claim status unverified: the result holds an observed precondition failure and missing evidence, so as a whole it is not verified.");
  }
  return lines;
}

// The same sentence with nothing but the collector id, for text that must not
// carry private wording. A precondition with no check has no such form: its
// sentence names a source path, which is private for an overlay record.
export function bareAbstentionLine(item) {
  if (item.check === null || item.check === undefined) return null;
  return `${abstentionSentence(item)}.`;
}
