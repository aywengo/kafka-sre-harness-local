import { createHash, randomBytes } from "node:crypto";
import { constants } from "node:fs";
import { mkdir, open } from "node:fs/promises";
import path from "node:path";
import { ONTOLOGY_PIN } from "./ontology-pin.mjs";
import { scrubText } from "./scrub.mjs";
import { CATEGORY, RULE, VERIFIER_COMMIT, VERIFIER_TOOLS, canonicalJson, failClosed, verdictOf } from "./verifier.mjs";
import { looksOpaque } from "./verifier-repair.mjs";

// An append-only, local record of every gate and verifier decision. A record
// holds enum words, pattern-checked ids, a hash of the request and a timestamp.
// It never holds the command, the arguments, a reason, a message or any other
// free text, so there is nothing in it to scrub after the fact. The only trace
// of a request is its SHA-256. This module has no function that rewrites,
// truncates, renames or deletes a file.

export const AUDIT_SCHEMA_VERSION = 1;
export const MAX_LINE_BYTES = 8192;

export const EVENTS = Object.freeze(["gate", "report", "proposal"]);
export const SOURCES = Object.freeze(["cli", "claude-code", "pi", "opencode"]);
export const TOOLS = Object.freeze(["gate", "triage", "health", "tick", "propose"]);
export const REQUEST_KINDS = Object.freeze(["command", "mcp-tool", "file-tool", "incident", "proposal"]);
// The five gate words. There is no sixth.
export const GATE_WORDS = Object.freeze(["allow", "ask", "deny", "redirect", "block"]);
const ACTION_CLASSES = ["read", "write", "destructive"];
const TRUSTS = ["read-only", "ask", "allow-all"];
const OWNERSHIPS = ["fresh", "stale", "missing"];
const VERDICTS = ["pass", "repair", "block", "escalate"];
const CLAIMS = ["observed", "cited", "unverified"];
const FAILURES = ["unknown-schema-or-version", "malformed-reply", "timeout"];
// details.judge.status of the pinned contract.
export const JUDGE_STATUSES = Object.freeze([
  "not-evaluated", "not-enabled", "deterministic-result-invalid", "not-reviewed",
  "pass", "warn", "escalate", "failed", "unverified-judge",
]);
const JUDGE_VERDICTS = ["pass", "warn", "escalate"];
export const OPERATOR_DECISIONS = Object.freeze(["approved", "rejected", "asked", "not-asked"]);

const HASH = /^sha256:[0-9a-f]{64}$/;
// 16 hex characters after cor_ stays under the 24-character opaque-token run.
export const CORRELATION_ID = /^cor_[a-z0-9]{8,32}$/;
export const INCIDENT_ID = /^inc_[A-Za-z0-9._-]{2,60}$/;
// Timeline --env uses the same safeId checks as an incident id. One character
// longer than an audit environment name, which is capped again at 63.
export const ENV_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
const ENVIRONMENT_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$/;
const COLLECTOR = /^harness:collector\/[a-z][a-z0-9-]{0,31}$/;
const REDIRECT = /^[a-z][a-z0-9-]*:[A-Za-z0-9][A-Za-z0-9-]*(?:\/[A-Za-z0-9][A-Za-z0-9-]*)*$/;
const MARKER = /SYNTHETIC-SECRET-MARKER/i;
const PEM_HEADER = /-----BEGIN /;

const MAX_ENVIRONMENTS = 8;
const MAX_COLLECTORS = 50;
const MAX_CODES = 12;
const MAX_RULES = 12;
const MAX_ID_LENGTH = 120;

function plain(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

function sha256(text) {
  return `sha256:${createHash("sha256").update(text, "utf8").digest("hex")}`;
}

// SHA-256 of a string's UTF-8 bytes, or of the key-sorted JSON of anything else.
// This is the only trace of a command or a proposal that is ever stored.
export function newCorrelationId() {
  return `cor_${randomBytes(8).toString("hex")}`;
}

// The value when safeId accepts it for this pattern, otherwise null.
export function acceptId(value, pattern) {
  return safeId(value, pattern) ? value : null;
}

export function hashRequest(value) {
  return sha256(typeof value === "string" ? value : canonicalJson(value ?? null));
}

// An MCP tool call is hashed as its name plus its canonical arguments.
export function hashToolCall(toolName, args) {
  return hashRequest({ tool: String(toolName ?? ""), arguments: args ?? null });
}

// The month file comes from the UTC timestamp, never from the local clock.
function clock(now) {
  return now instanceof Date && Number.isFinite(now.getTime()) ? now : new Date();
}

export function auditFile(dir, now = new Date()) {
  return path.join(dir, `${clock(now).toISOString().slice(0, 7)}.jsonl`);
}

// A value is kept only when it matches its pattern, is short, is not an opaque
// token, holds no synthetic marker or PEM header, and the scrubber leaves it alone.
function safeId(value, pattern, max = MAX_ID_LENGTH) {
  if (typeof value !== "string" || value === "" || value.length > max) return false;
  if (!pattern.test(value) || looksOpaque(value)) return false;
  if (MARKER.test(value) || PEM_HEADER.test(value)) return false;
  return scrubText(value) === value;
}

function missing(value) {
  return value === undefined || value === null;
}

// Collects the names of the fields that were dropped.
function holder() {
  const names = [];
  return { names, hold: (name) => { if (!names.includes(name)) names.push(name); } };
}

function pickEnum(value, allowed, name, hold) {
  if (missing(value)) return null;
  if (typeof value === "string" && allowed.includes(value)) return value;
  hold(name);
  return null;
}

function pickBool(value, fallback, name, hold) {
  if (missing(value)) return fallback;
  if (typeof value === "boolean") return value;
  hold(name);
  return fallback;
}

function pickId(value, pattern, name, hold, max = MAX_ID_LENGTH) {
  if (missing(value)) return null;
  if (safeId(value, pattern, max)) return value;
  hold(name);
  return null;
}

// A hash is a long run of hex by design, so it is checked by its shape alone.
function pickHash(value, hold) {
  if (missing(value)) return null;
  if (typeof value === "string" && HASH.test(value)) return value;
  hold("request_hash");
  return null;
}

function pickIds(value, pattern, cap, name, hold, max = MAX_ID_LENGTH) {
  if (missing(value)) return [];
  if (!Array.isArray(value)) {
    hold(name);
    return [];
  }
  const kept = [];
  for (const item of value) {
    if (safeId(item, pattern, max)) kept.push(item);
    else hold(name);
  }
  if (kept.length > cap) {
    hold(name);
    return kept.slice(0, cap);
  }
  return kept;
}

// A string that is already "a, b" or a list of names. Each name is checked alone.
function pickEnvironment(value, hold) {
  if (missing(value)) return null;
  const names = Array.isArray(value) ? value : typeof value === "string" ? (value === "" ? [] : value.split(", ")) : null;
  if (!names) {
    hold("environment");
    return null;
  }
  const kept = [];
  for (const name of names) {
    if (safeId(name, ENVIRONMENT_NAME, 63)) kept.push(name);
    else hold("environment");
  }
  if (kept.length > MAX_ENVIRONMENTS) {
    hold("environment");
    kept.length = MAX_ENVIRONMENTS;
  }
  return kept.length ? kept.join(", ") : null;
}

function buildGate(input, hold) {
  const gate = plain(input) ? input : {};
  return {
    action: pickEnum(gate.action, GATE_WORDS, "gate.action", hold),
    action_class: pickEnum(gate.actionClass, ACTION_CLASSES, "gate.action_class", hold),
    trust: pickEnum(gate.trust, TRUSTS, "gate.trust", hold),
    ownership: pickEnum(gate.ownership, OWNERSHIPS, "gate.ownership", hold),
    redirect_invariant: pickId(gate.redirectInvariant, REDIRECT, "gate.redirect_invariant", hold, 80),
  };
}

const PIN_STATUSES = ["release", "unreleased-commit"];
const RELEASE_TAG = /^v0\.3\.\d+$/;

function buildVerifier(input, hold) {
  const verifier = plain(input) ? input : {};
  return {
    called: pickBool(verifier.called, false, "verifier.called", hold),
    reviewed: pickBool(verifier.reviewed, false, "verifier.reviewed", hold),
    tool: pickEnum(verifier.tool, VERIFIER_TOOLS, "verifier.tool", hold),
    verdict: pickEnum(verifier.verdict, VERDICTS, "verifier.verdict", hold),
    claim_status: pickEnum(verifier.claimStatus, CLAIMS, "verifier.claim_status", hold),
    codes: pickIds(verifier.codes, CATEGORY, MAX_CODES, "verifier.codes", hold),
    rules: pickIds(verifier.rules, RULE, MAX_RULES, "verifier.rules", hold),
    failure_mode: pickEnum(verifier.failureMode, FAILURES, "verifier.failure_mode", hold),
  };
}

// The ontology identity the service returned. The configured verifier commit is
// a different field and is never copied from here. Absent means nothing was observed.
function buildService(input, hold) {
  const service = plain(input) ? input : {};
  return {
    pin_status: pickEnum(service.pin_status, PIN_STATUSES, "service.pin_status", hold),
    release_tag: pickId(service.release_tag, RELEASE_TAG, "service.release_tag", hold, 32),
    stale: pickBool(service.stale, false, "service.stale", hold),
  };
}

function buildJudge(input, hold) {
  const judge = plain(input) ? input : {};
  return {
    enabled: pickBool(judge.enabled, false, "judge.enabled", hold),
    called: pickBool(judge.called, false, "judge.called", hold),
    status: pickEnum(judge.status, JUDGE_STATUSES, "judge.status", hold),
    verdict: pickEnum(judge.verdict, JUDGE_VERDICTS, "judge.verdict", hold),
  };
}

// The closed record, version 1. Pure, and it never throws: anything that does
// not pass its check becomes null (or leaves its array) and is named in withheld.
// Unknown input fields are ignored, so a caller cannot slip free text in.
export function buildAuditRecord(fields, now = new Date()) {
  try {
    return buildRecord(fields, now);
  } catch {
    // An input that throws when read (a getter, a proxy) leaves only the minimal record.
    return { schema_version: AUDIT_SCHEMA_VERSION, timestamp: clock(now).toISOString(), event: null, request_hash: null, withheld: ["record"] };
  }
}

function buildRecord(fields, now) {
  const input = plain(fields) ? fields : {};
  const { names: withheld, hold } = holder();
  const timestamp = clock(now).toISOString();
  const environment = pickEnvironment(input.environment, hold);
  const record = {
    schema_version: AUDIT_SCHEMA_VERSION,
    timestamp,
    correlation_id: pickId(input.correlationId ?? input.correlation_id, CORRELATION_ID, "correlation_id", hold),
    incident_id: pickId(input.incidentId ?? input.incident_id, INCIDENT_ID, "incident_id", hold),
    event: pickEnum(input.event, EVENTS, "event", hold),
    source: pickEnum(input.source, SOURCES, "source", hold),
    tool: pickEnum(input.tool, TOOLS, "tool", hold),
    request_kind: pickEnum(input.requestKind, REQUEST_KINDS, "request_kind", hold),
    request_hash: pickHash(input.requestHash, hold),
    environment,
    environment_matched: environment === null ? null : pickBool(input.environmentMatched, null, "environment_matched", hold),
    collectors: pickIds(input.collectors, COLLECTOR, MAX_COLLECTORS, "collectors", hold, 64),
    gate: buildGate(input.gate, hold),
    verifier: buildVerifier(input.verifier, hold),
    judge: buildJudge(input.judge, hold),
    ontology: { version: ONTOLOGY_PIN.version, git_commit: ONTOLOGY_PIN.git_commit, bundle_digest: ONTOLOGY_PIN.bundle_digest },
    verifier_commit: VERIFIER_COMMIT,
    service: buildService(input.service, hold),
    final_verdict: pickEnum(input.finalVerdict, GATE_WORDS, "final_verdict", hold),
    operator: { decision: pickEnum(input.operator, OPERATOR_DECISIONS, "operator.decision", hold) ?? "not-asked" },
    withheld,
  };
  return guardRecord(record);
}

// The line as written. If it holds a marker, a PEM header, anything the scrubber
// would change, or is too long, a minimal record is written in its place.
export function guardRecord(record) {
  const line = JSON.stringify(record);
  const unsafe = MARKER.test(line) || PEM_HEADER.test(line) || scrubText(line) !== line || Buffer.byteLength(line) > MAX_LINE_BYTES;
  if (!unsafe) return record;
  return {
    schema_version: record.schema_version,
    timestamp: record.timestamp,
    event: record.event,
    request_hash: record.request_hash,
    withheld: ["record"],
  };
}

// The longest recordAudit waits for a write. A write that never returns (a hung
// mount) is then a failed write, so no caller waits on it for ever.
const AUDIT_TIMEOUT_MS = 2000;

// Append only, never follow a symlink, and never block on a named pipe: with
// O_NONBLOCK an open for writing on a pipe with no reader fails at once. A flag a
// platform lacks counts as zero.
const OPEN_FLAGS = (constants.O_WRONLY ?? 0) | (constants.O_APPEND ?? 0) | (constants.O_CREAT ?? 0)
  | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0);

async function writeRecord(dir, record, now) {
  if (typeof dir !== "string" || dir === "") throw new Error("The audit directory is not set.");
  // The parents (the outbox, where reports land) keep the default mode. Only the
  // audit folder itself is made 0700, and one that already exists is left alone.
  await mkdir(path.dirname(path.resolve(dir)), { recursive: true });
  try {
    await mkdir(dir, { mode: 0o700 });
  } catch (error) {
    if (error?.code !== "EEXIST") throw error;
  }
  const handle = await open(auditFile(dir, now), OPEN_FLAGS, 0o600);
  try {
    // Only a regular file is written to: not a pipe, a socket, a device or a directory.
    if (!(await handle.stat()).isFile()) throw new Error("The audit file is not a regular file.");
    await handle.appendFile(`${JSON.stringify(record)}\n`, "utf8");
  } finally {
    await handle.close();
  }
}

// One line, written through one handle in append mode. Throws when it cannot write.
export async function appendAudit(dir, fields, now = new Date()) {
  const record = buildAuditRecord(fields, now);
  await writeRecord(dir, record, now);
  return record;
}

// Never throws. A failed write is { ok: false } and changes nothing else: the
// caller keeps its gate word, its exit code and its output. The whole write is
// bounded by a timer. options: { timeoutMs, write } let a test shorten the bound
// or replace the writer.
export async function recordAudit(dir, fields, now = new Date(), options = {}) {
  let record = null;
  let timer = null;
  try {
    record = buildAuditRecord(fields, now);
    const write = typeof options?.write === "function" ? options.write : writeRecord;
    const limit = Number.isFinite(options?.timeoutMs) && options.timeoutMs > 0 ? options.timeoutMs : AUDIT_TIMEOUT_MS;
    const bound = new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error("The audit write timed out.")), limit);
    });
    const work = Promise.resolve().then(() => write(dir, record, now));
    // If the timer wins, a later failure of the write has nobody to tell.
    work.catch(() => undefined);
    await Promise.race([work, bound]);
    return { ok: true, record };
  } catch {
    return { ok: false, record };
  } finally {
    clearTimeout(timer);
  }
}

function given(value) {
  return typeof value === "string" && value !== "" ? value : null;
}

// --audit <dir>, else KAFKA_SRE_AUDIT, else <outbox>/audit (the CLI), else
// <root>/outbox/audit (a hook). Null when none of them is known.
export function resolveAuditDir({ flag, env = process.env, outbox, root } = {}) {
  const fromFlag = given(flag);
  if (fromFlag) return path.resolve(fromFlag);
  const fromEnv = given(env?.KAFKA_SRE_AUDIT);
  if (fromEnv) return path.resolve(fromEnv);
  const fromOutbox = given(outbox);
  if (fromOutbox) return path.join(path.resolve(fromOutbox), "audit");
  const fromRoot = given(root);
  if (fromRoot) return path.join(path.resolve(fromRoot), "outbox", "audit");
  return null;
}

// ---- what a decision point has in hand, turned into builder fields ----------------------------------

// The environment of a gate decision is "a, b", or "unmatched (a, b)" when no
// environment matched the target and every configured one was considered.
function environmentOf(decision) {
  const text = typeof decision?.environment === "string" ? decision.environment : "";
  if (text === "") return { names: [], matched: null };
  const unmatched = /^unmatched \(([\s\S]*)\)$/.exec(text);
  if (unmatched) return { names: unmatched[1].split(", ").filter(Boolean), matched: false };
  return { names: text.split(", ").filter(Boolean), matched: true };
}

// A gate decision (the object enforceShell, enforceArgv and enforceTool return).
// Its reason is never read.
export function decisionFields(decision) {
  const found = plain(decision) ? decision : {};
  const { names, matched } = environmentOf(found);
  return {
    environment: names,
    environmentMatched: matched,
    gate: {
      action: found.action,
      actionClass: found.actionClass,
      trust: found.trust,
      ownership: found.ownership,
      redirectInvariant: found.redirect?.invariant,
    },
  };
}

// A verifier review (what verifyGatedCommand returns). Its reason and its
// envelope's messages are never read. called is true when an HTTP call was
// attempted, including a fetch that threw. reviewed is true when this process
// made a verifier decision, including a local refusal that sent nothing. A
// review that did not check is neither.
export function reviewFields(review) {
  if (!plain(review) || review.checked !== true) return { called: false, reviewed: false };
  return {
    called: review.sent === true,
    reviewed: true,
    tool: review.envelope?.tool,
    verdict: review.verdict,
    claimStatus: review.claimStatus,
    codes: review.codes,
    rules: review.rules,
    failureMode: review.failureMode,
  };
}

// The identity the service returned, or the empty one when the review has none.
// The configured pin is not filled in here.
export function serviceFields(review) {
  const service = plain(review) ? review.service : null;
  if (!plain(service)) return { pin_status: null, release_tag: null, stale: false };
  return { pin_status: service.pin_status, release_tag: service.release_tag, stale: service.stale === true };
}

// The review a caller acts on when the verifier call itself threw.
export function failedReviewFields() {
  const envelope = failClosed("check_command", "tool-execution", "malformed");
  return reviewFields({ checked: true, sent: false, ...verdictOf(envelope), envelope });
}
