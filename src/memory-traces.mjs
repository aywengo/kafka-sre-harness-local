// Cheap session traces: memory/traces/YYYY-MM/<session>.jsonl. One short line
// per gated tool call, verifier block, repair outcome, diagnostic plan, and CLI
// run. They are the raw material `memory dream` rereads with hindsight. They
// are not a second source of truth, and nothing reads them to make a decision.
//
// This is a leaf module: scrub.mjs and Node only, so a hook can load it after
// its answer is written. A write takes no lock, and a failed write is
// { ok: false } and changes nothing else.

import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { lstat, mkdir, open, readdir, readFile } from "node:fs/promises";
import path from "node:path";
import { scrubText } from "./scrub.mjs";

export const TRACE_SOURCES = Object.freeze(["cli", "pi", "claude-code", "opencode"]);
export const TRACE_KINDS = Object.freeze([
  "tool-call", "verifier-block", "verifier-repair", "diagnostic-plan", "triage", "health", "propose", "incident-recorded", "ruled-out",
  "option-eval",
]);
// What an option-eval row may say about the score an operator was shown: which backend, how
// many options, and the numbers of the one that was chosen or ranked first. Numbers and fixed
// words only, so a row holds no text an option or a model wrote.
export const OPTION_EVAL_BACKENDS = Object.freeze(["deterministic", "local-logprobs", "jev"]);
export const OPTION_EVAL_OPERATORS = Object.freeze(["approved", "rejected", "selected", "not-asked", "shown"]);
const OPTION_EVAL_COUNTS = Object.freeze(["option_count", "selectable_count"]);
const OPTION_EVAL_PERCENTS = Object.freeze(["risk_pct", "solves_pct", "epistemic_cap_pct"]);
const MAX_OPTION_EVAL_COUNT = 32;
const GATE_ACTIONS = new Set(["allow", "ask", "deny", "redirect", "block"]);
const VERDICTS = new Set(["pass", "repair", "block", "escalate", "none"]);

const MONTH = /^\d{4}-\d{2}$/;
const SESSION = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
const ENV_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
const CORRELATION_ID = /^cor_[a-z0-9]{8,32}$/;
const INCIDENT_ID = /^inc_[A-Za-z0-9._-]{2,60}$/;
const MAX_SUMMARY = 300;
const MAX_ITEM = 200;
const MAX_ITEMS = 16;
const MAX_OUTCOME = 80;
const MAX_LINE_BYTES = 8192;
// A session file that has grown past this is left alone, so one runaway
// session cannot fill the disk.
const MAX_FILE_BYTES = 4 * 1024 * 1024;
const WRITE_TIMEOUT_MS = 1000;

const OPEN_FLAGS = (constants.O_WRONLY ?? 0) | (constants.O_APPEND ?? 0) | (constants.O_CREAT ?? 0)
  | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0);

function clock(now) {
  return now instanceof Date && Number.isFinite(now.getTime()) ? now : new Date();
}

// A session id that is safe as a file name. Anything else (a path, a dot
// name, an over-long id) becomes a hash of what was given, so two different
// ids never share a file and no id can leave the month folder.
export function safeSessionId(value) {
  const text = typeof value === "string" ? value.trim() : "";
  if (!text) return "";
  if (SESSION.test(text) && !text.includes("..") && scrubText(text) === text) return text;
  return `s-${createHash("sha256").update(text).digest("hex").slice(0, 24)}`;
}

// One line of free text: scrubbed, flattened, and cut.
function line(value, max) {
  if (value == null) return "";
  return scrubText(String(value)).replace(/\s+/g, " ").trim().slice(0, max);
}

function lineList(value) {
  if (value == null || value === "") return [];
  const items = Array.isArray(value) ? value : [value];
  const out = [];
  for (const item of items) {
    const text = line(item, MAX_ITEM);
    if (text && !out.includes(text)) out.push(text);
    if (out.length >= MAX_ITEMS) break;
  }
  return out;
}

// A gate decision names "a, b" or "unmatched (a, b)" when it is about more
// than one environment. A trace belongs to exactly one, or to none.
export function traceEnvironment(value) {
  // A gate decision names its environments as a list. One name is the
  // environment. None, or more than one, is no single environment.
  const single = Array.isArray(value) ? (value.length === 1 ? value[0] : "") : value;
  const text = typeof single === "string" ? single.trim() : "";
  return ENV_NAME.test(text) ? text : "";
}

// The one environment a gated call is about. A decision that matched one
// environment names it. A command the gate allowed names none, so its kube
// context is looked up: exactly one configured environment with that context
// is the environment. Anything else, and "unmatched (...)", is none.
export function traceEnvironmentFor(decision, command, environments) {
  const named = typeof decision?.environment === "string" ? decision.environment : "";
  if (named.startsWith("unmatched")) return "";
  if (named) return traceEnvironment(named.split(", ").filter(Boolean));
  if (typeof command !== "string" || !Array.isArray(environments)) return "";
  const context = /(?:^|\s)--context(?:=|\s+)([A-Za-z0-9][A-Za-z0-9._:@/-]{0,252})(?=\s|$)/.exec(command)?.[1];
  if (!context) return "";
  const matches = environments.filter((item) => item && item.kubeContext === context && typeof item.name === "string");
  return matches.length === 1 ? traceEnvironment(matches[0].name) : "";
}

function pick(value, pattern) {
  return typeof value === "string" && pattern.test(value) ? value : "";
}

// The option_eval summary of an option-eval row, checked, or null. Each field is optional. A
// field that is given and is not a whole number in its range, or one of the fixed words,
// drops the whole summary: half a score is not kept. A field that is not listed is ignored.
// Every field is read once, from its descriptor, so no getter is called.
export function optionEvalSummary(value) {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return null;
  const read = (name) => {
    const d = Object.getOwnPropertyDescriptor(value, name);
    if (!d) return { given: false };
    if (d.get !== undefined || d.set !== undefined || !Object.hasOwn(d, "value")) return { given: true, bad: true };
    return d.value === undefined ? { given: false } : { given: true, value: d.value };
  };
  const whole = (found, max) => Number.isInteger(found.value) && found.value >= 0 && found.value <= max;
  const out = {};
  const backend = read("backend");
  if (backend.given) {
    if (backend.bad || !OPTION_EVAL_BACKENDS.includes(backend.value)) return null;
    out.backend = backend.value;
  }
  for (const [names, max] of [[OPTION_EVAL_COUNTS, MAX_OPTION_EVAL_COUNT], [OPTION_EVAL_PERCENTS, 100]]) {
    for (const name of names) {
      const found = read(name);
      if (!found.given) continue;
      if (found.bad || !whole(found, max)) return null;
      out[name] = found.value;
    }
  }
  const operator = read("operator");
  if (operator.given) {
    if (operator.bad || !OPTION_EVAL_OPERATORS.includes(operator.value)) return null;
    out.operator = operator.value;
  }
  return Object.keys(out).length > 0 ? out : null;
}

// The closed row. Unknown input fields are ignored, an enum that does not
// match is left empty, and a kind or source that is not known is no row. Only
// an option-eval row may carry option_eval, and only when it is valid: every
// other kind has exactly the keys it always had.
export function buildTraceEntry(entry, now = new Date()) {
  const input = entry && typeof entry === "object" && !Array.isArray(entry) ? entry : {};
  const session = safeSessionId(input.session_id ?? input.sessionId);
  if (!session) return null;
  if (!TRACE_SOURCES.includes(input.source) || !TRACE_KINDS.includes(input.kind)) return null;
  const optionEval = input.kind === "option-eval" ? optionEvalSummary(input.option_eval ?? input.optionEval) : null;
  return {
    at: clock(now).toISOString(),
    session_id: session,
    source: input.source,
    environment: traceEnvironment(input.environment),
    correlation_id: pick(input.correlation_id ?? input.correlationId, CORRELATION_ID),
    incident_id: pick(input.incident_id ?? input.incidentId, INCIDENT_ID),
    kind: input.kind,
    gate_action: GATE_ACTIONS.has(input.gate_action ?? input.gateAction) ? (input.gate_action ?? input.gateAction) : "",
    verifier_verdict: VERDICTS.has(input.verifier_verdict ?? input.verifierVerdict) ? (input.verifier_verdict ?? input.verifierVerdict) : "",
    summary: line(input.summary, MAX_SUMMARY),
    ruled_out: lineList(input.ruled_out ?? input.ruledOut),
    verified_checks: lineList(input.verified_checks ?? input.verifiedChecks),
    outcome: line(input.outcome, MAX_OUTCOME),
    ...(optionEval ? { option_eval: optionEval } : {}),
  };
}

function contained(parent, child) {
  const relative = path.relative(parent, child);
  return relative !== "" && !relative.startsWith("..") && !path.isAbsolute(relative);
}

async function plainDir(dir) {
  try {
    await mkdir(dir, { mode: 0o700 });
  } catch (error) {
    if (error?.code !== "EEXIST") throw error;
  }
  const info = await lstat(dir);
  if (info.isSymbolicLink() || !info.isDirectory()) throw new Error("The trace folder is not a plain directory.");
}

async function writeTrace(memoryDir, row) {
  if (typeof memoryDir !== "string" || memoryDir === "") throw new Error("The memory directory is not set.");
  const root = path.resolve(memoryDir);
  const traces = path.join(root, "traces");
  const month = path.join(traces, row.at.slice(0, 7));
  const file = path.join(month, `${row.session_id}.jsonl`);
  if (!contained(root, traces) || !contained(traces, month) || !contained(month, file)) throw new Error("The trace path is not inside memory.");
  // The memory folder keeps its default mode. Only traces/ and the month are 0700.
  await mkdir(root, { recursive: true });
  await plainDir(traces);
  await plainDir(month);
  const text = `${JSON.stringify(row)}\n`;
  if (Buffer.byteLength(text) > MAX_LINE_BYTES) throw new Error("The trace line is too long.");
  const handle = await open(file, OPEN_FLAGS, 0o600);
  try {
    const info = await handle.stat();
    if (!info.isFile()) throw new Error("The trace file is not a regular file.");
    if (info.size > MAX_FILE_BYTES) throw new Error("The trace file is full.");
    await handle.appendFile(text, "utf8");
  } finally {
    await handle.close();
  }
}

// Never throws. { ok: true, entry } when the line was written, { ok: false }
// otherwise. The whole write is bounded by a timer, as an audit write is.
export async function appendSessionTrace(memoryDir, entry, now = new Date()) {
  let timer = null;
  try {
    const row = buildTraceEntry(entry, now);
    if (!row) return { ok: false, entry: null };
    const bound = new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error("The trace write timed out.")), WRITE_TIMEOUT_MS);
    });
    const work = writeTrace(memoryDir, row);
    work.catch(() => undefined);
    await Promise.race([work, bound]);
    return { ok: true, entry: row };
  } catch {
    return { ok: false, entry: null };
  } finally {
    clearTimeout(timer);
  }
}

// Rows from memory/traces, oldest first. options: { environment, since, until,
// sessionId }. environment is an exact match: a row for another environment, or
// for none, is not returned when one is named. A file or folder that is a
// symlink is not read, and a line that is not a trace row is skipped.
export async function readSessionTraces(memoryDir, options = {}) {
  const traces = path.join(path.resolve(memoryDir), "traces");
  const since = options.since ? Date.parse(options.since instanceof Date ? options.since.toISOString() : options.since) : -Infinity;
  const until = options.until ? Date.parse(options.until instanceof Date ? options.until.toISOString() : options.until) : Infinity;
  const session = options.sessionId === undefined ? null : safeSessionId(options.sessionId);
  const firstMonth = Number.isFinite(since) ? new Date(since).toISOString().slice(0, 7) : "";
  let months = [];
  try {
    months = await readdir(traces, { withFileTypes: true });
  } catch (error) {
    if (error.code === "ENOENT" || error.code === "ENOTDIR") return [];
    throw error;
  }
  const rows = [];
  for (const month of months.filter((entry) => entry.isDirectory() && !entry.isSymbolicLink() && MONTH.test(entry.name)).sort((a, b) => a.name.localeCompare(b.name))) {
    if (firstMonth && month.name < firstMonth) continue;
    const folder = path.join(traces, month.name);
    const names = await readdir(folder, { withFileTypes: true });
    for (const entry of names.sort((a, b) => a.name.localeCompare(b.name))) {
      if (!entry.isFile() || entry.isSymbolicLink() || !entry.name.endsWith(".jsonl")) continue;
      if (session !== null && entry.name !== `${session}.jsonl`) continue;
      let text;
      try {
        text = await readFile(path.join(folder, entry.name), "utf8");
      } catch {
        continue;
      }
      for (const raw of text.split("\n")) {
        if (!raw.trim()) continue;
        let row;
        try {
          row = JSON.parse(raw);
        } catch {
          continue;
        }
        if (!row || typeof row !== "object" || Array.isArray(row)) continue;
        if (!TRACE_KINDS.includes(row.kind) || !TRACE_SOURCES.includes(row.source)) continue;
        const at = Date.parse(row.at);
        if (!Number.isFinite(at) || at < since || at > until) continue;
        if (options.environment !== undefined && row.environment !== options.environment) continue;
        rows.push(row);
      }
    }
  }
  rows.sort((left, right) => Date.parse(left.at) - Date.parse(right.at));
  return rows;
}

function given(value) {
  return typeof value === "string" && value !== "" ? value : null;
}

function outsideRoot(root, target) {
  const relative = path.relative(path.resolve(root), path.resolve(target));
  return relative.startsWith("..") || path.isAbsolute(relative);
}

// Where a hook or a command writes its traces, or null for nowhere.
//   1. the memory folder the caller was given
//   2. KAFKA_SRE_MEMORY
//   3. <KAFKA_SRE_SANDBOX_WORKDIR>/memory
//   4. <root>/memory, unless the audit folder was pointed outside <root>
// A caller that sent its audit records somewhere else and named no memory
// folder was told about one place only, so nothing is written beside it.
// KAFKA_SRE_TRACES=0 turns traces off everywhere.
export function resolveTraceDir({ memoryDir, auditDir, env = process.env, root } = {}) {
  if (env?.KAFKA_SRE_TRACES === "0") return null;
  return resolveMemoryDir({ memoryDir, auditDir, env, root });
}

// The memory folder by the same four rules, whatever KAFKA_SRE_TRACES says: where an
// option-eval action row is written, and where the scorer reads decisions and episodes from.
// null when the caller named another place for its records and no memory folder.
export function resolveMemoryDir({ memoryDir, auditDir, env = process.env, root } = {}) {
  const explicit = given(memoryDir);
  if (explicit) return path.resolve(explicit);
  const fromEnv = given(env?.KAFKA_SRE_MEMORY);
  if (fromEnv) return path.resolve(fromEnv);
  const sandbox = given(env?.KAFKA_SRE_SANDBOX_WORKDIR);
  if (sandbox && sandbox.trim()) return path.join(path.resolve(sandbox), "memory");
  const base = given(root);
  if (!base) return null;
  for (const audit of [given(auditDir), given(env?.KAFKA_SRE_AUDIT)]) {
    if (audit && outsideRoot(base, audit)) return null;
  }
  return path.join(path.resolve(base), "memory");
}
