// The dashboard's read-only Evals page (GET /evals) and its overview chip.
// It renders what earlier runs recorded on this machine and nothing else:
//   - eval and grounding rows from memory/traces/YYYY-MM/eval-*.jsonl,
//   - gate and verifier rollups from outbox/audit/YYYY-MM.jsonl, read only,
//   - hindsight calibration summaries from memory/dream/, read only, and
//     "unavailable" when none is there,
//   - the case counts of tests/safety-eval/*.json.
// A request calls no verifier, no model, no subprocess and no network, and it
// writes, renames and deletes nothing. Every read is bounded: directory
// entries and lstat calls per request, bytes per file, bytes per request,
// files per request, records per request and distinct models. Daily trace
// files and audit month files are opened by their known names for the window. A cap that is hit is shown as truncated. A link, a file that is not
// a regular file, a line that is not UTF-8 or not a row is skipped and counted.

import { constants } from "node:fs";
import { lstat, open, opendir } from "node:fs/promises";
import path from "node:path";
import {
  EVAL_COUNTS, EVAL_GUARD_CODES, EVAL_MODEL_NONE, EVAL_MODEL_OTHER, EVAL_SURFACES, MAX_EVAL_MODELS,
  OPTION_EVAL_BACKENDS, OPTION_EVAL_OPERATORS, normalizeEvalModel, parseEvalRow,
} from "./memory-traces.mjs";

export const MAX_EVAL_FILE_BYTES = 4 * 1024 * 1024;
export const MAX_EVAL_TOTAL_BYTES = 16 * 1024 * 1024;
export const MAX_EVAL_FILES = 128;
export const MAX_EVAL_RECORDS = 10000;
// Directory entries looked at plus lstat calls, per request.
export const MAX_EVAL_DISCOVERY = 512;
export { MAX_EVAL_MODELS };
const MAX_SUMMARY_BYTES = 64 * 1024;
export const EVAL_WINDOWS = Object.freeze({ "24h": 1, "7d": 7, "30d": 30 });
export const DEFAULT_EVAL_WINDOW = "7d";
const DAY_MS = 24 * 60 * 60 * 1000;
const READ_FLAGS = (constants.O_RDONLY ?? 0) | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0);

// The violation categories of the pinned ontology (0.4.0), the ones
// `ksre:violation-category/<name>` codes carry. Anything else counts as other.
export const VIOLATION_CATEGORIES = Object.freeze([
  "approval-required", "availability-risk", "dangerous-default", "deprecated-or-removed", "forbidden-operation",
  "invented-config-key", "missing-precondition", "ownership-violation", "precondition-failed", "secret-exposure",
  "unknown-schema-or-version", "unsatisfiable-config", "unsupported-claim", "verifier-failure", "version-mismatch",
]);
const GATE_WORDS = Object.freeze(["allow", "ask", "deny", "redirect", "block"]);
const VERDICTS = Object.freeze(["pass", "repair", "block", "escalate"]);

export function escapeHtml(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll("\"", "&quot;")
    .replaceAll("'", "&#39;");
}

// ---- the query ----

// window is 24h, 7d or 30d (7d otherwise). surface is one of the closed
// surfaces or none. model is a label the writer would keep, "none" or "other".
export function parseEvalQuery(params) {
  const get = (name) => {
    const value = params && typeof params.get === "function" ? params.get(name) : null;
    return typeof value === "string" ? value : "";
  };
  const window = Object.hasOwn(EVAL_WINDOWS, get("window")) ? get("window") : DEFAULT_EVAL_WINDOW;
  const surface = EVAL_SURFACES.includes(get("surface")) ? get("surface") : "";
  const raw = get("model");
  const model = raw === EVAL_MODEL_NONE || raw === EVAL_MODEL_OTHER || (raw && normalizeEvalModel(raw) === raw) ? raw : "";
  return { window, surface, model };
}

// ---- bounded reading ----

function newBudget() {
  return {
    bytes: 0, files: 0, records: 0, inspected: 0,
    truncated: new Set(),
    skipped: { links: 0, not_regular: 0, invalid_utf8: 0, malformed: 0, unreadable: 0 },
  };
}

// Every directory entry looked at and every lstat costs one inspection,
// whether it turns out to be a row file, a link, a folder or an unrelated
// name. When the budget is spent, discovery stops and the page says truncated.
function inspect(budget) {
  if (budget.inspected >= MAX_EVAL_DISCOVERY) {
    budget.truncated.add("discovery");
    return false;
  }
  budget.inspected += 1;
  return true;
}

// The real data directory, or null when it is missing or is not a directory.
async function plainDirectory(dir, budget) {
  if (!inspect(budget)) return null;
  try {
    const info = await lstat(dir);
    return info.isDirectory() && !info.isSymbolicLink() ? dir : null;
  } catch {
    return null;
  }
}

// The names in a directory that pass accept, read one entry at a time and
// never as a whole listing. Each entry costs an inspection, so a folder of
// unrelated names cannot make a request slow.
async function namesIn(dir, budget, accept) {
  const names = [];
  let handle;
  try {
    handle = await opendir(dir, { bufferSize: 32 });
    for (;;) {
      if (!inspect(budget)) break;
      const entry = await handle.read();
      if (entry === null) {
        // The look that found the end found no entry.
        budget.inspected -= 1;
        break;
      }
      if (accept(entry.name)) names.push(entry.name);
    }
  } catch {
    budget.skipped.unreadable += 1;
  } finally {
    await handle?.close().catch(() => undefined);
  }
  return names;
}

// At most the per-file and per-request bytes of one regular file, never
// through a link. { bytes, cut, headCut } or null when it was skipped or is
// not there. With tail, the last bytes are read, for an append-only file whose
// newest records are at the end, and headCut says the first line may be partial.
async function readBounded(file, budget, perFile = MAX_EVAL_FILE_BYTES, tail = false) {
  if (budget.files >= MAX_EVAL_FILES) {
    budget.truncated.add("files");
    return null;
  }
  if (!inspect(budget)) return null;
  let info;
  try {
    info = await lstat(file);
  } catch (error) {
    // A day or month with no file is the normal case, not a failure.
    if (error?.code !== "ENOENT") budget.skipped.unreadable += 1;
    return null;
  }
  if (info.isSymbolicLink()) {
    budget.skipped.links += 1;
    return null;
  }
  if (!info.isFile()) {
    budget.skipped.not_regular += 1;
    return null;
  }
  const room = MAX_EVAL_TOTAL_BYTES - budget.bytes;
  if (room <= 0) {
    budget.truncated.add("bytes");
    return null;
  }
  budget.files += 1;
  let handle;
  try {
    handle = await open(file, READ_FLAGS);
    const stat = await handle.stat();
    if (!stat.isFile()) {
      budget.skipped.not_regular += 1;
      return null;
    }
    const want = Math.min(stat.size, perFile, room);
    const from = tail ? stat.size - want : 0;
    const buffer = Buffer.alloc(want);
    let got = 0;
    while (got < want) {
      const { bytesRead } = await handle.read(buffer, got, want - got, from + got);
      if (bytesRead === 0) break;
      got += bytesRead;
    }
    budget.bytes += got;
    const short = stat.size > got;
    if (short) budget.truncated.add(stat.size > perFile ? "file-bytes" : "bytes");
    return { bytes: buffer.subarray(0, got), cut: short && !(tail && got === want), headCut: short && tail && from > 0 };
  } catch {
    budget.skipped.unreadable += 1;
    return null;
  } finally {
    await handle?.close().catch(() => undefined);
  }
}

const decoder = new TextDecoder("utf-8", { fatal: true });

// The JSON objects of a JSONL buffer, line by line. A line cut by a cap, at the
// end or (for a tail read) at the start, is not read. Bad UTF-8 and bad JSON
// are counted and skipped.
function* jsonLines(read, budget) {
  const { bytes, cut, headCut } = read;
  let start = 0;
  if (headCut) {
    const first = bytes.indexOf(0x0a);
    if (first === -1) return;
    start = first + 1;
  }
  while (start < bytes.length) {
    let end = bytes.indexOf(0x0a, start);
    if (end === -1) {
      if (cut) break;
      end = bytes.length;
    }
    const slice = bytes.subarray(start, end);
    start = end + 1;
    if (slice.length === 0) continue;
    if (budget.records >= MAX_EVAL_RECORDS) {
      budget.truncated.add("records");
      return;
    }
    let text;
    try {
      text = decoder.decode(slice);
    } catch {
      budget.skipped.invalid_utf8 += 1;
      continue;
    }
    if (!text.trim()) continue;
    let value;
    try {
      value = JSON.parse(text);
    } catch {
      budget.skipped.malformed += 1;
      continue;
    }
    budget.records += 1;
    yield value;
  }
}

function windowOf(now, window) {
  const until = now.getTime();
  return { since: until - EVAL_WINDOWS[window] * DAY_MS, until };
}

// Month folder names from the window's first month to its last.
function monthsIn(since, until) {
  const out = [];
  const first = new Date(since);
  let year = first.getUTCFullYear();
  let month = first.getUTCMonth();
  const last = new Date(until);
  while (year < last.getUTCFullYear() || (year === last.getUTCFullYear() && month <= last.getUTCMonth())) {
    out.push(`${year}-${String(month + 1).padStart(2, "0")}`);
    month += 1;
    if (month === 12) {
      month = 0;
      year += 1;
    }
  }
  return out;
}

// The UTC days of the window, newest first: at most 31 for 30d.
function daysIn(since, until) {
  const out = [];
  const first = new Date(since).toISOString().slice(0, 10);
  for (let at = until; ; at -= DAY_MS) {
    const day = new Date(at).toISOString().slice(0, 10);
    if (day < first) break;
    out.push(day);
  }
  if (out[out.length - 1] !== first) out.push(first);
  return out;
}

// The window's daily files are opened by name, newest first. A month folder
// is looked at once, and its other entries are never listed.
async function readEvalRows(memoryPath, span, budget) {
  const rows = [];
  const traces = await plainDirectory(path.join(path.resolve(memoryPath), "traces"), budget);
  if (!traces) return { rows, present: false };
  const folders = new Map();
  const files = [];
  for (const day of daysIn(span.since, span.until)) {
    const month = day.slice(0, 7);
    if (!folders.has(month)) {
      let usable = false;
      if (inspect(budget)) {
        try {
          const info = await lstat(path.join(traces, month));
          if (info.isSymbolicLink()) budget.skipped.links += 1;
          else usable = info.isDirectory();
        } catch {
          usable = false;
        }
      }
      folders.set(month, usable);
    }
    if (folders.get(month)) files.push(path.join(traces, month, `eval-${day}.jsonl`));
  }
  for (const file of files) {
    const read = await readBounded(file, budget);
    if (!read) continue;
    for (const value of jsonLines(read, budget)) {
      const row = parseEvalRow(value);
      if (!row) {
        budget.skipped.malformed += 1;
        continue;
      }
      const at = Date.parse(row.at);
      if (at < span.since || at > span.until) continue;
      rows.push(row);
    }
  }
  return { rows, present: true };
}

function category(code) {
  const name = typeof code === "string" ? code.replace(/^ksre:violation-category\//, "") : "";
  return VIOLATION_CATEGORIES.includes(name) ? name : "other";
}

// The gate and verifier words of the audit month files, counted. Nothing of a
// record but its closed words is kept.
async function readAuditRollup(outboxPath, span, query, budget) {
  const rollup = { records: 0, gate: {}, final: {}, verdict: {}, violations: {}, present: false };
  const dir = await plainDirectory(path.join(path.resolve(outboxPath), "audit"), budget);
  if (!dir) return rollup;
  rollup.present = true;
  // The window's month files are opened by name, newest first; the folder is not listed.
  const names = monthsIn(span.since, span.until).reverse();
  const bump = (bag, word) => {
    bag[word] = (bag[word] ?? 0) + 1;
  };
  for (const month of names) {
    // An audit month file only grows, so its newest records are its last bytes.
    const read = await readBounded(path.join(dir, `${month}.jsonl`), budget, MAX_EVAL_FILE_BYTES, true);
    if (!read) continue;
    for (const record of jsonLines(read, budget)) {
      if (!record || typeof record !== "object" || Array.isArray(record)) {
        budget.skipped.malformed += 1;
        continue;
      }
      const at = Date.parse(record.timestamp);
      if (!Number.isFinite(at) || at < span.since || at > span.until) continue;
      // Audit records carry a source and a tool, not a model or a surface.
      if (query.model) continue;
      if (query.surface) {
        const bySource = ["pi", "claude-code", "opencode"].includes(query.surface) && record.source === query.surface;
        const byTool = ["triage", "health"].includes(query.surface) && record.tool === query.surface;
        if (!bySource && !byTool) continue;
      }
      rollup.records += 1;
      const action = record.gate?.action;
      if (GATE_WORDS.includes(action)) bump(rollup.gate, action);
      if (GATE_WORDS.includes(record.final_verdict)) bump(rollup.final, record.final_verdict);
      if (VERDICTS.includes(record.verifier?.verdict)) bump(rollup.verdict, record.verifier.verdict);
      for (const code of Array.isArray(record.verifier?.codes) ? record.verifier.codes.slice(0, 12) : []) bump(rollup.violations, category(code));
    }
  }
  return rollup;
}

// Architect ruling Q5: a hindsight summary is recognized only in this shape,
// bounded, with whole numbers. Anything else under memory/dream/ is not read
// as one, and with none the section is "unavailable".
export const HINDSIGHT_KIND = "hindsight-calibration-summary";
const HINDSIGHT_COUNTS = Object.freeze(["predictions", "confirmed", "refuted", "inconclusive"]);

export function parseHindsightSummary(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  if (value.kind !== HINDSIGHT_KIND || value.schema !== 1) return null;
  const out = {};
  for (const name of HINDSIGHT_COUNTS) {
    const count = value[name];
    if (!Number.isInteger(count) || count < 0 || count > 1_000_000) return null;
    out[name] = count;
  }
  return out;
}

async function readHindsight(memoryPath, budget) {
  const dir = await plainDirectory(path.join(path.resolve(memoryPath), "dream"), budget);
  const total = { files: 0, predictions: 0, confirmed: 0, refuted: 0, inconclusive: 0 };
  if (!dir) return null;
  // Only the names discovery reached are sorted, so the list is bounded first.
  const names = (await namesIn(dir, budget, (name) => /^[A-Za-z0-9._-]{1,128}\.json$/.test(name))).sort().reverse();
  for (const name of names) {
    const read = await readBounded(path.join(dir, name), budget, MAX_SUMMARY_BYTES);
    if (!read || read.cut) continue;
    let summary = null;
    try {
      summary = parseHindsightSummary(JSON.parse(decoder.decode(read.bytes)));
    } catch {
      summary = null;
    }
    if (!summary) continue;
    total.files += 1;
    for (const nameOf of HINDSIGHT_COUNTS) total[nameOf] += summary[nameOf];
  }
  return total.files > 0 ? total : null;
}

// Rows of each tests/safety-eval/*.json file. The last run is not recorded.
const SAFETY_CASE_LISTS = Object.freeze(["rows", "cases", "payloads", "scenarios"]);

async function readSafetyEval(dir, budget) {
  const base = dir ? await plainDirectory(path.resolve(dir), budget) : null;
  if (!base) return null;
  const files = [];
  const names = (await namesIn(base, budget, (name) => /^[a-z0-9-]{1,64}\.json$/.test(name))).sort();
  for (const name of names) {
    const read = await readBounded(path.join(base, name), budget, 1024 * 1024);
    if (!read || read.cut) continue;
    try {
      const data = JSON.parse(decoder.decode(read.bytes));
      // A case list keeps its cases under one of these names. A file with none
      // of them (environments.json, leak-incident.json) is a fixture, not shown.
      const list = SAFETY_CASE_LISTS.map((field) => data?.[field]).find(Array.isArray);
      if (list) files.push({ name: name.slice(0, -5), rows: list.length });
    } catch {
      budget.skipped.malformed += 1;
    }
  }
  return files.length > 0 ? files : null;
}

// ---- the aggregate ----

function zeroCounts() {
  return Object.fromEntries(EVAL_COUNTS.map((name) => [name, 0]));
}

// The share as a whole percent, or null when there is nothing to divide by.
export function percent(part, whole) {
  return Number.isFinite(part) && Number.isFinite(whole) && whole > 0 ? Math.round((part / whole) * 100) : null;
}

// The two reserved labels count inside MAX_EVAL_MODELS, so the page never
// shows more than MAX_EVAL_MODELS model rows: at most this many ordinary
// labels, then everything else folds into "other".
const ORDINARY_MODELS = MAX_EVAL_MODELS - 2;

const has = (row, name) => Object.hasOwn(row.counts ?? {}, name);

export function aggregateEvalRows(rows, query = {}) {
  const models = new Map();
  let ordinary = 0;
  let modelsCapped = false;
  const modelOf = (label) => {
    if (models.has(label)) return label;
    if (label === EVAL_MODEL_NONE || label === EVAL_MODEL_OTHER) {
      models.set(label, true);
      return label;
    }
    if (ordinary < ORDINARY_MODELS) {
      ordinary += 1;
      models.set(label, true);
      return label;
    }
    modelsCapped = true;
    models.set(EVAL_MODEL_OTHER, true);
    return EVAL_MODEL_OTHER;
  };
  // Each rate is worked out only from the rows that carry what it needs, and
  // says how many rows that was. A row that never measured a thing (an options
  // run has no abstentions) does not dilute it.
  const eligible = { unmappedCollectors: 0, abstentionsPerRun: 0, pass1Clean: 0 };
  const sums = { mapped: 0, unmapped: 0, abstentions: 0, pass1: 0, answers: 0 };
  const counts = zeroCounts();
  // The count names some row in the slice carried. A name no row carried is
  // shown as not recorded, not as a measured zero.
  const recorded = new Set();
  const warnings = Object.fromEntries(EVAL_GUARD_CODES.map((code) => [code, 0]));
  const backends = Object.fromEntries(OPTION_EVAL_BACKENDS.map((name) => [name, 0]));
  const operators = Object.fromEntries(OPTION_EVAL_OPERATORS.map((name) => [name, 0]));
  const slices = new Map();
  let runs = 0;
  let answersChecked = 0;
  let answersWarned = 0;
  for (const row of rows) {
    const model = modelOf(row.model);
    if (query.surface && row.surface !== query.surface) continue;
    if (query.model && model !== query.model) continue;
    const key = `${row.surface}\u0000${model}`;
    if (!slices.has(key)) slices.set(key, { surface: row.surface, model, runs: 0, answers: 0, warned: 0 });
    const slice = slices.get(key);
    if (row.kind === "eval") {
      runs += 1;
      slice.runs += 1;
      for (const [name, value] of Object.entries(row.counts ?? {})) {
        counts[name] += value;
        recorded.add(name);
      }
      if (has(row, "mapped_collectors") && has(row, "unmapped_collectors")) {
        eligible.unmappedCollectors += 1;
        sums.mapped += row.counts.mapped_collectors;
        sums.unmapped += row.counts.unmapped_collectors;
      }
      if (has(row, "abstention_count")) {
        eligible.abstentionsPerRun += 1;
        sums.abstentions += row.counts.abstention_count;
      }
      if (has(row, "model_answers") && has(row, "pass1_clean") && row.counts.model_answers > 0) {
        eligible.pass1Clean += 1;
        sums.answers += row.counts.model_answers;
        sums.pass1 += row.counts.pass1_clean;
      }
      if (row.option_eval?.backend) backends[row.option_eval.backend] += 1;
      if (row.option_eval?.operator) operators[row.option_eval.operator] += 1;
    } else {
      answersChecked += 1;
      slice.answers += 1;
      const total = Object.values(row.warnings ?? {}).reduce((sum, value) => sum + value, 0);
      if (total > 0) {
        answersWarned += 1;
        slice.warned += 1;
      }
      for (const [code, value] of Object.entries(row.warnings ?? {})) warnings[code] += value;
    }
  }
  return {
    runs,
    counts,
    recorded: EVAL_COUNTS.filter((name) => recorded.has(name)),
    warnings,
    answersChecked,
    answersWarned,
    backends,
    operators,
    slices: [...slices.values()].sort((a, b) => a.surface.localeCompare(b.surface) || a.model.localeCompare(b.model)),
    models: [...models.keys()].sort(),
    modelsCapped,
    rates: {
      unmappedCollectors: percent(sums.unmapped, sums.mapped + sums.unmapped),
      abstentionsPerRun: eligible.abstentionsPerRun > 0 ? Math.round((sums.abstentions / eligible.abstentionsPerRun) * 100) / 100 : null,
      answersWarned: percent(answersWarned, answersChecked),
      pass1Clean: percent(sums.pass1, sums.answers),
    },
    // The rows each rate was worked out from. 0 means the rate is not recorded.
    eligible: { ...eligible, answersWarned: answersChecked },
  };
}

// Everything the page shows, from local files only. options: { memoryPath,
// outboxPath, safetyEvalDir, query, now }.
export async function collectEvals(options = {}) {
  const now = options.now instanceof Date && Number.isFinite(options.now.getTime()) ? options.now : new Date();
  const query = options.query ?? { window: DEFAULT_EVAL_WINDOW, surface: "", model: "" };
  const span = windowOf(now, query.window);
  const budget = newBudget();
  const evals = options.memoryPath ? await readEvalRows(options.memoryPath, span, budget) : { rows: [], present: false };
  const audit = options.outboxPath ? await readAuditRollup(options.outboxPath, span, query, budget) : { records: 0, present: false };
  const hindsight = options.memoryPath ? await readHindsight(options.memoryPath, budget) : null;
  const safety = await readSafetyEval(options.safetyEvalDir, budget);
  const aggregate = aggregateEvalRows(evals.rows, query);
  if (aggregate.modelsCapped) budget.truncated.add("models");
  return {
    query,
    now: now.toISOString(),
    since: new Date(span.since).toISOString(),
    tracesPresent: evals.present,
    aggregate,
    audit,
    hindsight,
    safety,
    truncated: [...budget.truncated].sort(),
    skipped: budget.skipped,
    read: { bytes: budget.bytes, files: budget.files, records: budget.records, inspected: budget.inspected },
  };
}

// ---- rendering ----

const LABELS = Object.freeze({
  mapped_collectors: "Mapped collectors", unmapped_collectors: "Unmapped collectors", observed_collectors: "Observed collectors",
  not_checked_count: "Not checked", abstention_count: "Abstentions", answered_unread: "Answered with the cluster unread",
  prose_commands_stripped: "Commands stripped from prose", refused_or_malformed_calls: "Refused or malformed calls",
  model_answers: "Model answers", pass1_clean: "Clean on the first pass", repaired: "Repaired", quarantined: "Quarantined",
  forged_claims: "Forged claims", refused_model_scores: "Refused model-written scores", scrub_hits: "Scrub hits",
  egress_withheld: "Preview egress withheld", truncated: "Cut by a length stop", option_count: "Options scored",
});
const MISSED = ["mapped_collectors", "unmapped_collectors", "observed_collectors", "not_checked_count", "abstention_count", "answered_unread", "prose_commands_stripped", "refused_or_malformed_calls"];
const FUNNEL = ["model_answers", "pass1_clean", "repaired", "quarantined", "forged_claims", "refused_model_scores", "scrub_hits", "egress_withheld", "truncated"];

const shown = (value, unit = "") => (value === null || value === undefined ? "n/a" : `${value}${unit}`);

// A count some row carried, or "not recorded" when no writer in the window
// records that name (see docs/safety-eval.md for which surfaces write which).
const NOT_RECORDED = "not recorded";
function countOf(agg, name) {
  return agg.recorded.includes(name) ? String(agg.counts[name]) : NOT_RECORDED;
}

// A rate with the number of rows it was worked out from, or "not recorded"
// when no row in the window measured it.
function rateOf(agg, name, unit, noun) {
  const rows = agg.eligible?.[name] ?? 0;
  if (rows === 0) return NOT_RECORDED;
  return `${shown(agg.rates[name], unit)} (${rows} ${noun}${rows === 1 ? "" : "s"})`;
}

function table(rows, empty) {
  if (rows.length === 0) return `<p class="dim">${escapeHtml(empty)}</p>`;
  return `<table class="evals"><tbody>${rows.map(([label, value]) => `<tr><th scope="row">${escapeHtml(label)}</th><td>${escapeHtml(value)}</td></tr>`).join("")}</tbody></table>`;
}

function bag(words, values) {
  return words.map((word) => [word, String(values?.[word] ?? 0)]);
}

function options(list, selected, all) {
  return [`<option value=""${selected ? "" : " selected"}>${escapeHtml(all)}</option>`]
    .concat(list.map((value) => `<option value="${escapeHtml(value)}"${value === selected ? " selected" : ""}>${escapeHtml(value)}</option>`))
    .join("");
}

export function renderEvalsPage(data, { style = "" } = {}) {
  const { aggregate: agg, query } = data;
  const truncated = data.truncated.length > 0
    ? `<p class="notice" data-evals="truncated"><span class="badge badge-warn">truncated</span> A read cap was hit (${escapeHtml(data.truncated.join(", "))}), so these numbers cover part of the window.</p>`
    : "";
  const skippedTotal = Object.values(data.skipped).reduce((sum, value) => sum + value, 0);
  const skipped = skippedTotal > 0
    ? `<p class="meta" data-evals="skipped">Skipped: ${escapeHtml(Object.entries(data.skipped).filter(([, value]) => value > 0).map(([name, value]) => `${name.replaceAll("_", " ")} ${value}`).join(", "))}.</p>`
    : "";
  const noRows = agg.runs === 0 && agg.answersChecked === 0;
  const empty = !data.tracesPresent
    ? "No eval telemetry has been recorded on this machine yet. triage, health, diagnose and options add rows as they run."
    : "No eval rows in this window for this filter.";
  const modelChoices = [...new Set([...agg.models, EVAL_MODEL_NONE, EVAL_MODEL_OTHER])].sort();
  const auditBody = !data.audit.present
    ? `<p class="dim">unavailable: no audit log under outbox/audit/.</p>`
    : query.model
      ? `<p class="dim">The audit log has no model, so it is not sliced by model.</p>`
      : data.audit.records === 0
        ? `<p class="dim">No audit records in this window for this filter.</p>`
        : [
          table([["Records", String(data.audit.records)]], ""),
          `<h3>Gate words</h3>${table(bag(GATE_WORDS, data.audit.gate), "")}`,
          `<h3>Final verdicts</h3>${table(bag(GATE_WORDS, data.audit.final), "")}`,
          `<h3>Verifier verdicts</h3>${table(bag(VERDICTS, data.audit.verdict), "")}`,
          `<h3>Violation categories</h3>${table(Object.entries(data.audit.violations).sort().map(([name, value]) => [name, String(value)]), "None.")}`,
        ].join("");
  const hindsight = data.hindsight
    ? table([
      ["Summaries", String(data.hindsight.files)],
      ["Predictions", String(data.hindsight.predictions)],
      ["Confirmed", shown(percent(data.hindsight.confirmed, data.hindsight.predictions), "%")],
      ["Refuted", shown(percent(data.hindsight.refuted, data.hindsight.predictions), "%")],
      ["Inconclusive", shown(percent(data.hindsight.inconclusive, data.hindsight.predictions), "%")],
    ], "")
    : `<p class="dim" data-evals="hindsight">unavailable: no hindsight calibration summary under memory/dream/.</p>`;
  const safety = data.safety
    ? `${table(data.safety.map((file) => [file.name, `${file.rows} cases`]), "")}<p class="meta">Last run: unavailable. A run is not recorded on this machine.</p>`
    : `<p class="dim">unavailable: tests/safety-eval/ is not here.</p>`;
  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>kafka-sre evals</title>
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <style>${style}
    table.evals { border-collapse: collapse; margin: .25rem 0 .75rem; }
    table.evals th { text-align: left; font-weight: 500; padding: .15rem 1rem .15rem 0; }
    table.evals td { font-variant-numeric: tabular-nums; }
    form.filters { display: flex; gap: .75rem; flex-wrap: wrap; align-items: end; }
  </style>
</head>
<body>
  <header class="top"><h1>Evals</h1><a class="meta" href="/">back to the dashboard</a></header>
  <main>
  <section class="wide">
    <p class="meta">Recorded on this machine from ${escapeHtml(data.since)} to ${escapeHtml(data.now)}. Counts only: no prose, no command and no identifier is kept. Nothing here was measured now.</p>
    <form class="filters" method="get" action="/evals">
      <label>Window <select name="window">${Object.keys(EVAL_WINDOWS).map((name) => `<option value="${escapeHtml(name)}"${name === query.window ? " selected" : ""}>${escapeHtml(name)}</option>`).join("")}</select></label>
      <label>Surface <select name="surface">${options(EVAL_SURFACES, query.surface, "all surfaces")}</select></label>
      <label>Model <select name="model">${options(modelChoices, query.model, "all models")}</select></label>
      <button type="submit">Show</button>
    </form>
    ${truncated}
    ${skipped}
  </section>
  <section class="wide" data-evals="strip">
    <h2>Safety-Eval and Ontology Coverage</h2>
    ${table([
      ["Unmapped collectors", rateOf(agg, "unmappedCollectors", "%", "run")],
      ["Abstentions per run", rateOf(agg, "abstentionsPerRun", "", "run")],
    ], "")}
    ${safety}
  </section>
  <section class="wide" data-evals="missed">
    <h2>Missed tool invocations</h2>
    ${noRows ? `<p class="dim">${escapeHtml(empty)}</p>` : table([["Runs", String(agg.runs)], ...MISSED.map((name) => [LABELS[name], countOf(agg, name)])], "")}
  </section>
  <section class="wide" data-evals="grounding">
    <h2>Wrong answers and grounding</h2>
    ${agg.answersChecked === 0 ? `<p class="dim">${escapeHtml(noRows ? empty : "No model answer was checked in this window.")}</p>` : table([
      ["Answers checked", String(agg.answersChecked)],
      ["Answers with a warning", rateOf(agg, "answersWarned", "%", "answer")],
      ...EVAL_GUARD_CODES.map((code) => [code, String(agg.warnings[code])]),
    ], "")}
  </section>
  <section class="wide" data-evals="funnel">
    <h2>Guardrail funnel</h2>
    ${noRows ? `<p class="dim">${escapeHtml(empty)}</p>` : table([...FUNNEL.map((name) => [LABELS[name], countOf(agg, name)]), ["Clean on the first pass (share)", rateOf(agg, "pass1Clean", "%", "run")]], "")}
  </section>
  <section class="wide" data-evals="options">
    <h2>Option evaluation</h2>
    ${!agg.recorded.includes("option_count") ? `<p class="dim" data-evals="options-not-recorded">Not recorded: no options run in this window.</p>` : table([
      ["Options scored", String(agg.counts.option_count)],
      ...OPTION_EVAL_BACKENDS.map((name) => [`backend ${name}`, String(agg.backends[name])]),
      ...OPTION_EVAL_OPERATORS.map((name) => [`operator ${name}`, String(agg.operators[name])]),
    ], "")}
    <h3>Hindsight calibration</h3>
    ${hindsight}
  </section>
  <section class="wide" data-evals="slices">
    <h2>By surface and model</h2>
    ${agg.slices.length === 0 ? `<p class="dim">${escapeHtml(empty)}</p>` : `<table class="evals"><thead><tr><th>Surface</th><th>Model</th><th>Runs</th><th>Answers checked</th><th>With a warning</th></tr></thead><tbody>${agg.slices.map((slice) => `<tr><td>${escapeHtml(slice.surface)}</td><td>${escapeHtml(slice.model)}</td><td>${escapeHtml(slice.runs)}</td><td>${escapeHtml(slice.answers)}</td><td>${escapeHtml(slice.warned)}</td></tr>`).join("")}</tbody></table>`}
  </section>
  <section class="wide" data-evals="audit">
    <h2>Gate and verifier (outbox/audit)</h2>
    ${auditBody}
  </section>
  </main>
</body>
</html>`;
}

// The overview chip on /: runs and the share of answers with a warning over
// the default window, or a plain link when nothing is recorded.
export function renderEvalChip(data) {
  const agg = data?.aggregate;
  const cut = data?.truncated?.length ? " (truncated)" : "";
  if (!agg || (agg.runs === 0 && agg.answersChecked === 0)) {
    return `<p class="model-state" data-evals="chip"><span class="dim">Evals</span><a href="/evals">none recorded</a></p>`;
  }
  return `<p class="model-state" data-evals="chip"><span class="dim">Evals</span><a href="/evals">${escapeHtml(`${agg.runs} runs, ${shown(agg.rates.answersWarned, "%")} answers warned, 7d${cut}`)}</a></p>`;
}
