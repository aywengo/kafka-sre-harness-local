// Cheap session traces: memory/traces/YYYY-MM/<session>.jsonl. One short line
// per gated tool call, verifier block, repair outcome, diagnostic plan, and CLI
// run. They are the raw material `memory dream` rereads with hindsight. They
// are not a second source of truth, and nothing reads them to make a decision.
//
// This is a leaf module: scrub.mjs and Node only, so a hook can load it after
// its answer is written. A session trace write takes no lock. An eval write
// takes a short lockfile beside its daily file (see takeLock). A failed write
// is { ok: false } and changes nothing else.

import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { lstat, mkdir, open, readdir, readFile, unlink } from "node:fs/promises";
import path from "node:path";
import { scrubText } from "./scrub.mjs";

export const TRACE_SOURCES = Object.freeze(["cli", "pi", "claude-code", "opencode"]);
export const TRACE_KINDS = Object.freeze([
  "tool-call", "verifier-block", "verifier-repair", "diagnostic-plan", "triage", "health", "propose", "incident-recorded", "ruled-out",
  "option-eval",
]);
// What an option-eval row may say about the score an operator was shown: which backend, how
// many options, and the numbers of the one that was chosen or ranked first. Numbers and fixed
// words, and no label or driver. A caller that hands over the structured options may add
// `candidates`: for each option a short canonical key of what was proposed, where it pointed
// and its numbers, each checked and left alone by the scrubber, so `memory dream` can tell
// later which score led to which outcome.
export const OPTION_EVAL_BACKENDS = Object.freeze(["deterministic", "local-logprobs", "jev"]);
export const OPTION_EVAL_OPERATORS = Object.freeze(["approved", "rejected", "selected", "not-asked", "shown"]);
const OPTION_EVAL_COUNTS = Object.freeze(["option_count", "selectable_count"]);
const OPTION_EVAL_PERCENTS = Object.freeze(["risk_pct", "solves_pct", "epistemic_cap_pct"]);
const OPTION_EVAL_CLAMP_COUNTS = Object.freeze(["dec_fence_count", "inc_fence_count"]);
export const MAX_OPTION_EVAL_COUNT = 32;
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
export const MAX_LINE_BYTES = 8192;
// A session file that has grown past this is left alone, so one runaway
// session cannot fill the disk.
export const MAX_FILE_BYTES = 4 * 1024 * 1024;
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

// One own field of a plain object or one index of an array, from its descriptor: no getter
// is called. strict also refuses a field that is not enumerable.
function ownField(holder, name, strict = false) {
  const d = Object.getOwnPropertyDescriptor(holder, name);
  if (!d) return { given: false };
  if (d.get !== undefined || d.set !== undefined || !Object.hasOwn(d, "value")) return { given: true, bad: true };
  if (strict && d.enumerable !== true) return { given: true, bad: true };
  return d.value === undefined ? { given: false } : { given: true, value: d.value };
}

function plainObject(value) {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

// The items of an array, each read from its descriptor, or null: not an array, too short,
// too long, a hole, or an index that is an accessor.
function ownItems(value, min, max) {
  if (!Array.isArray(value)) return null;
  const length = Object.getOwnPropertyDescriptor(value, "length")?.value;
  if (!Number.isInteger(length) || length < min || length > max) return null;
  const items = [];
  for (let index = 0; index < length; index += 1) {
    const found = ownField(value, String(index), true);
    if (!found.given || found.bad) return null;
    items.push(found.value);
  }
  return items;
}

const OPTION_EVAL_DECISION_ID = /^DEC-\d{4}-\d{3,}$/;
const OPTION_EVAL_TARGET_PART = /^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$/;
const OPTION_EVAL_TARGET_KEYS = Object.freeze(["kind", "namespace", "resource"]);
const OPTION_EVAL_FLAGS = Object.freeze(["is_diagnostic", "dec_fenced", "inc_fenced"]);
const MAX_OPTION_EVAL_DECISIONS = 8;
const MAX_OPTION_EVAL_HYPOTHESIS = 160;
const SHA256_HEX = /^[0-9a-f]{64}$/;
// What a hashed candidate may still say in plain words: what was done, from this list, and
// to what kind of thing, from the next. Nothing else of the option is kept beside its hashes.
export const OPTION_EVAL_VERBS = Object.freeze([
  "get", "describe", "logs", "top", "diff", "explain", "api-resources", "version", "auth can-i",
  "list", "verify", "generate", "delete", "apply", "patch", "replace", "create", "edit",
  "scale", "autoscale", "cordon", "uncordon", "drain", "taint", "label", "annotate",
  "exec", "attach", "cp", "port-forward",
  "rollout restart", "rollout undo", "rollout pause", "rollout resume", "rollout status", "rollout history",
  "set image", "set env", "set resources",
  "install", "upgrade", "uninstall", "rollback",
  "alter", "reset-offsets", "delete-offsets", "execute", "add", "remove", "reconcile", "tool",
]);
export const OPTION_EVAL_TARGET_KINDS = Object.freeze([
  "pod", "statefulset", "deployment", "replicaset", "daemonset", "job", "cronjob", "service",
  "configmap", "secret", "persistentvolumeclaim", "pvc", "node", "namespace",
  "kafka", "kafkatopic", "kafkauser", "kafkaconnect", "kafkaconnector", "kafkamirrormaker2",
  "kafkabridge", "kafkarebalance", "kafkanodepool", "strimzipodset",
  "application", "certificate", "release", "topic", "group", "broker", "connector", "entity",
]);
// Control characters and the line and paragraph separators: a hypothesis is one line.
const NOT_ONE_LINE = /[\u0000-\u001f\u007f-\u009f\u2028\u2029]/;

function decisionIdList(value, min) {
  const items = ownItems(value, min, MAX_OPTION_EVAL_DECISIONS);
  if (!items || items.some((item) => typeof item !== "string" || !OPTION_EVAL_DECISION_ID.test(item))) return null;
  return items;
}

// One scored option of an option-eval row, checked, or null: the canonical key of what was
// proposed (never a label or a driver), where it pointed, the environment it was about, its
// two numbers and whether it was refused.
function optionEvalCandidate(value) {
  if (!plainObject(value)) return null;
  const read = (name) => ownField(value, name, true);
  const out = {};
  // Exactly one of the two: the key in plain text, or its SHA-256 from a live surface.
  const hypothesis = read("hypothesis");
  const hashed = read("hypothesis_sha256");
  if (hypothesis.given === hashed.given) return null;
  if (hypothesis.given) {
    if (hypothesis.bad || typeof hypothesis.value !== "string") return null;
    const text = hypothesis.value;
    if (text.length < 1 || text.length > MAX_OPTION_EVAL_HYPOTHESIS || text !== text.trim() || NOT_ONE_LINE.test(text) || scrubText(text) !== text) return null;
    out.hypothesis = text;
  } else {
    if (hashed.bad || typeof hashed.value !== "string" || !SHA256_HEX.test(hashed.value)) return null;
    out.hypothesis_sha256 = hashed.value;
  }
  const verb = read("verb");
  if (verb.given) {
    if (verb.bad || typeof verb.value !== "string" || !OPTION_EVAL_VERBS.includes(verb.value)) return null;
    out.verb = verb.value;
  }
  // true says the command was its tool, its verb, its target and a namespace, and nothing else:
  // no other flag and no other word. Only such an option may be matched to prose that names it.
  const bare = read("bare_action");
  if (bare.given) {
    if (bare.bad || typeof bare.value !== "boolean") return null;
    if (bare.value) out.bare_action = true;
  }
  const target = read("target");
  const targetHash = read("target_sha256");
  // A target is named in plain text or by its hash, never both.
  if (target.given && targetHash.given) return null;
  if (targetHash.given) {
    if (targetHash.bad || typeof targetHash.value !== "string" || !SHA256_HEX.test(targetHash.value)) return null;
    out.target_sha256 = targetHash.value;
  }
  // The namespace of a hashed target, as a hash of its own. Never beside a plain target.
  const namespaceHash = read("target_namespace_sha256");
  if (namespaceHash.given) {
    if (target.given || namespaceHash.bad || typeof namespaceHash.value !== "string" || !SHA256_HEX.test(namespaceHash.value)) return null;
    out.target_namespace_sha256 = namespaceHash.value;
  }
  const targetKind = read("target_kind");
  if (targetKind.given) {
    if (targetKind.bad || typeof targetKind.value !== "string" || !OPTION_EVAL_TARGET_KINDS.includes(targetKind.value)) return null;
    out.target_kind = targetKind.value;
  }
  // A kind that is not on the list, as a hash. Never beside a listed kind or a plain target.
  const kindHash = read("target_kind_sha256");
  if (kindHash.given) {
    if (target.given || targetKind.given || kindHash.bad || typeof kindHash.value !== "string" || !SHA256_HEX.test(kindHash.value)) return null;
    out.target_kind_sha256 = kindHash.value;
  }
  // The fingerprint of a GitOps change: a SHA-256 of the manifest the option proposed, beside
  // a plain or a hashed hypothesis. It tells two changes of one resource apart. No word of
  // the manifest is kept.
  const change = read("change_sha256");
  if (change.given) {
    if (change.bad || typeof change.value !== "string" || !SHA256_HEX.test(change.value)) return null;
    out.change_sha256 = change.value;
  }
  // The one environment the write gate resolved for this option, or "" when it resolved none.
  // Without the field, the option is about the environment of its row.
  const environment = read("environment");
  if (environment.given) {
    if (environment.bad || typeof environment.value !== "string" || (environment.value !== "" && !ENV_NAME.test(environment.value))) return null;
    out.environment = environment.value;
  }
  if (target.given) {
    if (target.bad || !plainObject(target.value)) return null;
    const kept = {};
    for (const key of OPTION_EVAL_TARGET_KEYS) {
      const part = ownField(target.value, key, true);
      if (!part.given) continue;
      if (part.bad || typeof part.value !== "string" || !OPTION_EVAL_TARGET_PART.test(part.value) || scrubText(part.value) !== part.value) return null;
      kept[key] = part.value;
    }
    if (Object.keys(kept).length > 0) out.target = kept;
  }
  for (const name of ["risk_pct", "solves_pct"]) {
    const found = read(name);
    if (!found.given || found.bad || !Number.isInteger(found.value) || found.value < 0 || found.value > 100) return null;
    out[name] = found.value;
  }
  const blocked = read("blocked");
  if (!blocked.given || blocked.bad || typeof blocked.value !== "boolean") return null;
  out.blocked = blocked.value;
  for (const name of OPTION_EVAL_FLAGS) {
    const found = read(name);
    if (!found.given) continue;
    if (found.bad || typeof found.value !== "boolean") return null;
    out[name] = found.value;
  }
  const decisions = read("decision_ids");
  if (decisions.given) {
    const ids = decisions.bad ? null : decisionIdList(decisions.value, 0);
    if (!ids) return null;
    if (ids.length > 0) out.decision_ids = ids;
  }
  return out;
}

// The option_eval summary of an option-eval row, checked, or null. Each field is optional. A
// field that is given and is not a whole number in its range, one of the fixed words, a list
// of decision ids or a list of checked candidates drops the whole summary: half a score is not
// kept. A field that is not listed is ignored. Every field and every list item is read once,
// from its descriptor, so no getter is called.
export function optionEvalSummary(value) {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return null;
  const read = (name) => ownField(value, name);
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
  // How many options a decision in force, or a past incident, held back.
  for (const name of OPTION_EVAL_CLAMP_COUNTS) {
    const found = ownField(value, name, true);
    if (!found.given) continue;
    if (found.bad || !whole(found, MAX_OPTION_EVAL_COUNT)) return null;
    out[name] = found.value;
  }
  const decisions = ownField(value, "decision_ids", true);
  if (decisions.given) {
    const ids = decisions.bad ? null : decisionIdList(decisions.value, 1);
    if (!ids) return null;
    out.decision_ids = ids;
  }
  const candidates = ownField(value, "candidates", true);
  if (candidates.given) {
    const items = candidates.bad ? null : ownItems(candidates.value, 1, MAX_OPTION_EVAL_COUNT);
    if (!items) return null;
    const kept = [];
    for (const item of items) {
      const candidate = optionEvalCandidate(item);
      if (!candidate) return null;
      kept.push(candidate);
    }
    out.candidates = kept;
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

async function writeTrace(memoryDir, row, fileName = `${row.session_id}.jsonl`, strictCap = false, beforeWrite = null) {
  if (typeof memoryDir !== "string" || memoryDir === "") throw new Error("The memory directory is not set.");
  const root = path.resolve(memoryDir);
  const traces = path.join(root, "traces");
  const month = path.join(traces, row.at.slice(0, 7));
  const file = path.join(month, fileName);
  if (!contained(root, traces) || !contained(traces, month) || !contained(month, file)) throw new Error("The trace path is not inside memory.");
  // The memory folder keeps its default mode. Only traces/ and the month are 0700.
  await mkdir(root, { recursive: true });
  await plainDir(traces);
  await plainDir(month);
  const text = `${JSON.stringify(row)}\n`;
  if (Buffer.byteLength(text) > MAX_LINE_BYTES) throw new Error("The trace line is too long.");
  if (!strictCap) return appendLine(file, text, false);
  // An eval file's size check and its append are one step across processes:
  // two writers near the cap could otherwise both pass the check. Lines from
  // this process join one queue for the file, and one drainer appends them
  // under the lockfile, so only other processes contend for it.
  return new Promise((resolve, reject) => {
    let queue = evalQueues.get(file);
    if (!queue) {
      queue = { lines: [], draining: false };
      evalQueues.set(file, queue);
    }
    queue.lines.push({ text, beforeWrite, resolve, reject });
    if (!queue.draining) drainEvalQueue(file, queue);
  });
}

// At most this many queued lines are appended under one hold of the lock.
const MAX_LINES_PER_LOCK = 64;
const evalQueues = new Map();

async function drainEvalQueue(file, queue) {
  queue.draining = true;
  while (queue.lines.length > 0) {
    const turn = queue.lines.splice(0, MAX_LINES_PER_LOCK);
    let release = null;
    let handle = null;
    let failure = null;
    const errors = new Map();
    try {
      release = await takeLock(`${file}.lock`);
      handle = await open(file, OPEN_FLAGS, 0o600);
      for (const item of turn) {
        try {
          await appendTo(handle, item.text, true, item.beforeWrite);
        } catch (error) {
          errors.set(item, error);
        }
      }
    } catch (error) {
      failure = error;
    } finally {
      await handle?.close().catch(() => undefined);
      await release?.();
    }
    // Each writer hears back only once the lock is released.
    for (const item of turn) {
      const error = failure ?? errors.get(item);
      if (error) item.reject(error);
      else item.resolve();
    }
  }
  queue.draining = false;
  evalQueues.delete(file);
}

// The lock beside an eval file: one file made with O_CREAT|O_EXCL|O_NOFOLLOW,
// so only one writer holds it. A lock that is there is never removed or moved
// by anyone but its holder, however old it is: its age says nothing about
// whether the holder is alive, and a paused holder that has already checked the
// size will still append. A writer that cannot take the lock within
// LOCK_WAIT_MS gives up and writes nothing ({ ok: false }). A lock that is a
// link or not a regular file is never touched, and nothing is written. A lock
// left by a writer that was killed stops eval rows for that UTC day only: the
// next day has its own file and its own lock, and the old lock can be deleted
// by hand once no harness process is running.
// At most LOCK_WAIT_MS of waiting, inside the eval write's 1000 ms timer.
const LOCK_WAIT_MS = 600;
const LOCK_RETRY_MS = 10;
const LOCK_FLAGS = (constants.O_WRONLY ?? 0) | (constants.O_CREAT ?? 0) | (constants.O_EXCL ?? 0) | (constants.O_NOFOLLOW ?? 0);

async function takeLock(lockPath) {
  const deadline = Date.now() + LOCK_WAIT_MS;
  for (;;) {
    let handle = null;
    try {
      handle = await open(lockPath, LOCK_FLAGS, 0o600);
    } catch (error) {
      if (error?.code !== "EEXIST") throw error;
    }
    if (handle) {
      let ino;
      try {
        ino = (await handle.stat()).ino;
      } catch (error) {
        // Without its inode the lock cannot be told apart from another's, so
        // it is left in place rather than removed by name.
        await handle.close().catch(() => undefined);
        throw error;
      }
      return async () => {
        // The holder closes its handle, then removes the lock only while the
        // name still points at the file it made.
        await handle.close().catch(() => undefined);
        try {
          if ((await lstat(lockPath)).ino === ino) await unlink(lockPath);
        } catch {
          // Already gone.
        }
      };
    }
    let held = null;
    try {
      held = await lstat(lockPath);
    } catch (error) {
      // Released between the two calls: try again at once. Anything else fails.
      if (error?.code !== "ENOENT") throw error;
    }
    if (held && (held.isSymbolicLink() || !held.isFile())) throw new Error("The eval lock is not a regular file.");
    if (Date.now() >= deadline) throw new Error("The eval file is busy.");
    if (held) {
      await new Promise((resolve) => {
        setTimeout(resolve, LOCK_RETRY_MS + Math.floor(Math.random() * LOCK_RETRY_MS));
      });
    }
  }
}

async function appendLine(file, text, strictCap) {
  const handle = await open(file, OPEN_FLAGS, 0o600);
  try {
    await appendTo(handle, text, strictCap);
  } finally {
    await handle.close();
  }
}

async function appendTo(handle, text, strictCap, beforeWrite = null) {
  const info = await handle.stat();
  if (!info.isFile()) throw new Error("The trace file is not a regular file.");
  if (info.size > MAX_FILE_BYTES) throw new Error("The trace file is full.");
  // An eval file never grows past the cap, even by one line.
  if (strictCap && info.size + Buffer.byteLength(text) > MAX_FILE_BYTES) throw new Error("The eval file is full.");
  // A test's barrier only; null in production.
  if (beforeWrite) await beforeWrite();
  // One write of the whole line through an O_APPEND handle, so two writers
  // never interleave inside a line.
  const bytes = Buffer.from(text, "utf8");
  const { bytesWritten } = await handle.write(bytes, 0, bytes.length, null);
  if (bytesWritten !== bytes.length) throw new Error("The trace line was cut short.");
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

// ---- eval telemetry: counts and closed words only ----
//
// One eval row per run of triage, health, diagnose or options, and one
// grounding row per model answer, in memory/traces/YYYY-MM/eval-YYYY-MM-DD.jsonl.
// A row holds a timestamp, a kind, a surface, a normalized model label, whole
// numbers under closed names, and closed words. Never a warning sentence, a
// property, a value, prose, a command, a path, an environment or any other
// identifier. readSessionTraces skips these rows: their kinds are not trace kinds.

export const EVAL_SURFACES = Object.freeze(["triage", "health", "diagnose", "options", "pi", "claude-code", "opencode"]);
export const EVAL_KINDS = Object.freeze(["eval", "grounding"]);
// The six codes of MODEL_GUARD_CODES in src/model-guard.mjs, repeated here
// because this module imports nothing of the harness but scrub.mjs. A test
// keeps the two lists equal.
export const EVAL_GUARD_CODES = Object.freeze([
  "all-clear-with-findings", "live-state-unread", "unknown-identifier", "unobserved-lag", "invented-property", "version-mismatched-property",
]);
export const EVAL_COUNTS = Object.freeze([
  // missed tool invocations
  "mapped_collectors", "unmapped_collectors", "observed_collectors", "not_checked_count", "abstention_count",
  "answered_unread", "prose_commands_stripped", "refused_or_malformed_calls",
  // guardrail and option-scorer funnel
  "model_answers", "pass1_clean", "repaired", "quarantined", "forged_claims", "refused_model_scores",
  "scrub_hits", "egress_withheld", "truncated", "option_count",
]);
export const MAX_EVAL_COUNT = 1_000_000;
export const MAX_EVAL_MODELS = 32;
export const EVAL_MODEL_NONE = "none";
export const EVAL_MODEL_OTHER = "other";
const EVAL_SCHEMA = 1;
const EVAL_MODEL = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,31}(?:\/[A-Za-z0-9][A-Za-z0-9._:-]{0,63})?$/;
const RESERVED_MODEL = new Set(["__proto__", "constructor", "prototype"]);

// Architect ruling Q3: a model label is kept when it is one name, or one
// org/name pair, of 1 to 64 safe characters that the scrubber leaves alone.
// Everything else is "other".
export function normalizeEvalModel(value) {
  if (typeof value !== "string") return EVAL_MODEL_OTHER;
  if (value.length < 1 || value.length > 64 || !EVAL_MODEL.test(value)) return EVAL_MODEL_OTHER;
  if (value.includes("..") || value.includes("://") || RESERVED_MODEL.has(value)) return EVAL_MODEL_OTHER;
  if (value.split("/").some((part) => RESERVED_MODEL.has(part))) return EVAL_MODEL_OTHER;
  return scrubText(value) === value ? value : EVAL_MODEL_OTHER;
}

// The file a day's eval rows go to.
export function evalFileName(now) {
  return `eval-${clock(now).toISOString().slice(0, 10)}.jsonl`;
}

function evalCount(value) {
  return Number.isInteger(value) && value >= 0 ? Math.min(value, MAX_EVAL_COUNT) : null;
}

// Reads a plain object's own data fields only: no getter runs.
function ownData(value) {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return {};
  const out = {};
  for (const name of Object.keys(value)) {
    const d = Object.getOwnPropertyDescriptor(value, name);
    if (d && Object.hasOwn(d, "value")) out[name] = d.value;
  }
  return out;
}

// The closed row, or null. Unknown names are dropped, a count that is not a
// whole number is dropped, and an unknown kind or surface is no row.
export function buildEvalEntry(entry, now = new Date()) {
  const input = ownData(entry);
  if (!EVAL_KINDS.includes(input.kind) || !EVAL_SURFACES.includes(input.surface)) return null;
  const row = {
    at: clock(now).toISOString(),
    eval_schema: EVAL_SCHEMA,
    kind: input.kind,
    surface: input.surface,
    model: input.model === EVAL_MODEL_NONE ? EVAL_MODEL_NONE : normalizeEvalModel(input.model),
  };
  if (input.kind === "eval") {
    const given = ownData(input.counts);
    const counts = {};
    for (const name of EVAL_COUNTS) {
      const count = evalCount(given[name]);
      if (count !== null) counts[name] = count;
    }
    row.counts = counts;
    const option = ownData(input.option_eval);
    const backend = OPTION_EVAL_BACKENDS.includes(option.backend) ? option.backend : "";
    const operator = OPTION_EVAL_OPERATORS.includes(option.operator) ? option.operator : "";
    if (backend || operator) row.option_eval = { backend, operator };
  } else {
    const given = ownData(input.warnings);
    const warnings = {};
    for (const code of EVAL_GUARD_CODES) {
      const count = evalCount(given[code]);
      if (count !== null && count > 0) warnings[code] = count;
    }
    row.warnings = warnings;
  }
  return row;
}

// A row read back from a file, checked again as if it were being written:
// what does not hold is null, so a hand-edited line cannot carry text through.
export function parseEvalRow(value) {
  const input = ownData(value);
  if (input.eval_schema !== EVAL_SCHEMA || typeof input.at !== "string") return null;
  const at = Date.parse(input.at);
  if (!Number.isFinite(at) || new Date(at).toISOString() !== input.at) return null;
  if (typeof input.model !== "string" || (input.model !== EVAL_MODEL_NONE && normalizeEvalModel(input.model) !== input.model)) return null;
  const row = buildEvalEntry({ ...input }, new Date(at));
  if (!row) return null;
  const known = new Set(["at", "eval_schema", "kind", "surface", "model", "counts", "warnings", "option_eval"]);
  if (Object.keys(input).some((name) => !known.has(name))) return null;
  return row;
}

// Never throws. { ok: true, entry } when the line was written, { ok: false }
// otherwise: a bad row, a line over MAX_LINE_BYTES, a full file, a folder that
// is a link, a write that fails or that outlasts its timer.
// testing.beforeWrite is a barrier for tests only: a function awaited under the
// lock, after the size check and before the write. Nothing in src passes it,
// and anything that is not a function is ignored.
export async function appendEvalTrace(memoryDir, entry, now = new Date(), testing = {}) {
  let timer = null;
  try {
    const row = buildEvalEntry(entry, now);
    if (!row) return { ok: false, entry: null };
    const text = JSON.stringify(row);
    // The last word on leaks: a row the scrubber would change is not written.
    if (scrubText(text) !== text) return { ok: false, entry: null };
    const bound = new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error("The eval write timed out.")), WRITE_TIMEOUT_MS);
    });
    const beforeWrite = typeof testing?.beforeWrite === "function" ? testing.beforeWrite : null;
    const work = writeTrace(memoryDir, row, evalFileName(new Date(row.at)), true, beforeWrite);
    work.catch(() => undefined);
    await Promise.race([work, bound]);
    return { ok: true, entry: row };
  } catch {
    return { ok: false, entry: null };
  } finally {
    clearTimeout(timer);
  }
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
