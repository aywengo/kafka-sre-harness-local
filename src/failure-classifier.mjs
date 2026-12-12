// Deterministic classes for a failed read. No model, no npm dependency, and
// nothing here rewrites harness or collector source. A contract break becomes
// a scrubbed packet under outbox/failures/ and, when a memory directory is
// given, a gap flag that points at that packet.

import { createHash } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import path from "node:path";
import { scrubText } from "./scrub.mjs";

export const FAILURE_CLASS = Object.freeze({
  TEMPORARY: "TEMPORARY",
  NEEDS_HUMAN: "NEEDS_HUMAN",
  BAD_ARGUMENTS: "BAD_ARGUMENTS",
  CONTRACT_VIOLATION: "CONTRACT_VIOLATION",
});

// Retries after the first attempt. Two retries is three attempts, inside the
// bound of two or three. Callers may set 0 to turn retries off. Values above
// 3 are clamped so a config mistake cannot loop.
export const DEFAULT_RETRY_CAP = 2;
export const MAX_RETRY_CAP = 3;

const TEMPORARY_STATUS = new Set([429, 502, 503, 504]);
const HUMAN_STATUS = new Set([401, 403]);
const ARGUMENT_STATUS = new Set([400, 404, 422]);

// Status fields the corpus fixtures pin. A live object that lacks one is a
// contract break, not a healthy resource with a blank.
export const RESOURCE_FIELDS = Object.freeze({
  kafka: Object.freeze([
    Object.freeze({ path: "status.conditions", ready: true }),
    Object.freeze({ path: "status.kafkaVersion", alt: "spec.kafka.version" }),
  ]),
  kafkaconnect: Object.freeze([
    Object.freeze({ path: "status.replicas" }),
    Object.freeze({ path: "status.conditions", ready: true }),
  ]),
  kafkaconnector: Object.freeze([
    Object.freeze({ path: "status.conditions", ready: true }),
    Object.freeze({ path: "status.connectorStatus.connector.state" }),
    Object.freeze({ path: "status.connectorStatus.tasks" }),
  ]),
  pod: Object.freeze([Object.freeze({ path: "status.phase" })]),
});

const NAMED_KINDS = new Set(["kafka", "kafkaconnect"]);

export const FIXTURE_HINTS = Object.freeze({
  kafka: "tests/collector-corpus.test.mjs fixtures/collector/kafka.strimzi.io-v1beta2-kafka-3.9.0/kafka.json",
  kafkaconnect: "tests/collector-corpus.test.mjs fixtures/collector/kafka.strimzi.io-v1beta2-kafka-3.9.0/kafkaconnect.json",
  kafkaconnector: "tests/collector-corpus.test.mjs fixtures/collector/kafka.strimzi.io-v1beta2-kafka-3.9.0/kafkaconnector.json",
  pod: "tests/collector-corpus.test.mjs fixtures/collector/kafka.strimzi.io-v1beta2-kafka-3.9.0/pod.json",
  event: "tests/collector-corpus.test.mjs fixtures/collector/kafka.strimzi.io-v1beta2-kafka-3.9.0/event.json",
  registry: "tests/collector-corpus.test.mjs Schema Registry GET /subjects returns a JSON array of subject names",
  verifier: "tests/verifier.test.mjs",
  disk: "tests/disk.test.mjs",
  connect: "tests/connect.test.mjs",
});

const LABELS = Object.freeze({
  kafka: "Kafka",
  kafkaconnect: "KafkaConnect",
  kafkaconnector: "KafkaConnector",
  pod: "Pod",
  event: "Event",
  registry: "Schema Registry",
  verifier: "verifier",
  disk: "disk",
  connect: "connect",
});

export function retryCap(value) {
  if (value === undefined || value === null || value === "") return DEFAULT_RETRY_CAP;
  const n = Number(value);
  if (!Number.isInteger(n) || n < 0) return DEFAULT_RETRY_CAP;
  return Math.min(n, MAX_RETRY_CAP);
}

function pack(cls, fields = {}) {
  return {
    class: cls,
    retry: cls === FAILURE_CLASS.TEMPORARY,
    status: fields.status ?? null,
    exitCode: fields.exitCode ?? null,
    code: fields.code ?? "",
    check: fields.check ?? "",
    collector: fields.collector ?? "",
    message: fields.message ?? "",
    hint: fields.hint || FIXTURE_HINTS[fields.collector] || "",
  };
}

function httpFrom(text) {
  const labeled = /(?:HTTP|status code|Error)\s+(\d{3})\b/i.exec(text);
  return labeled ? Number(labeled[1]) : undefined;
}

function classForStatus(status) {
  if (TEMPORARY_STATUS.has(status)) return FAILURE_CLASS.TEMPORARY;
  if (HUMAN_STATUS.has(status)) return FAILURE_CLASS.NEEDS_HUMAN;
  if (ARGUMENT_STATUS.has(status)) return FAILURE_CLASS.BAD_ARGUMENTS;
  return null;
}

// One failure, from an HTTP status, an errno, or text kubectl and fetch leave
// behind. Unknown failures are NEEDS_HUMAN so they are not retried as if they
// were a blip. The original message is kept for the caller to show.
export function classifyFailure(input = {}) {
  const message = String(input.message ?? "");
  const status = Number.isInteger(input.status) ? input.status : httpFrom(message);
  const code = String(input.code ?? "");
  const base = {
    status: Number.isInteger(status) ? status : null,
    exitCode: Number.isInteger(input.exitCode) ? input.exitCode : null,
    code,
    collector: input.collector ?? "",
    message,
    check: input.contract ? String(input.contract) : "",
    hint: input.hint ?? "",
  };

  if (input.contract) return pack(FAILURE_CLASS.CONTRACT_VIOLATION, base);

  if (code === "ECONNREFUSED" || /ECONNREFUSED|connection refused/i.test(message)) {
    return pack(FAILURE_CLASS.NEEDS_HUMAN, base);
  }
  if (code === "ENOENT") return pack(FAILURE_CLASS.NEEDS_HUMAN, base);
  if (/Forbidden|Unauthorized|expired token|token has expired|invalid_grant|OIDC|provide credentials/i.test(message)) {
    return pack(FAILURE_CLASS.NEEDS_HUMAN, base);
  }
  if (status != null && classForStatus(status) === FAILURE_CLASS.NEEDS_HUMAN) {
    return pack(FAILURE_CLASS.NEEDS_HUMAN, base);
  }

  const timedOut = input.timedOut === true
    || input.name === "TimeoutError"
    || input.name === "AbortError"
    || code === "ETIMEDOUT"
    || code === "ECONNRESET"
    || code === "EAI_AGAIN"
    || code === "EPIPE"
    || /timed out|timeout|throttl|context deadline exceeded/i.test(message)
    // kubectl prints a 429 or a 503 as a reason word, with no status number.
    || /TooManyRequests|too many requests|ServiceUnavailable|service unavailable/i.test(message);
  if (timedOut || (status != null && classForStatus(status) === FAILURE_CLASS.TEMPORARY)) {
    return pack(FAILURE_CLASS.TEMPORARY, base);
  }

  if (status != null && classForStatus(status) === FAILURE_CLASS.BAD_ARGUMENTS) {
    return pack(FAILURE_CLASS.BAD_ARGUMENTS, base);
  }
  if (/unknown flag|unknown shorthand|doesn't have a resource type|does not have a resource type|no matches for kind|\(NotFound\)|\(BadRequest\)|\(Unprocessable\)/i.test(message)) {
    return pack(FAILURE_CLASS.BAD_ARGUMENTS, base);
  }

  // A status we do not list (500 among them) is not retried. Treating every
  // server error as transient is how a stuck call hides.
  return pack(FAILURE_CLASS.NEEDS_HUMAN, base);
}

export function classifyThrown(error) {
  if (error?.failure?.class) return error.failure;
  const code = typeof error?.code === "string" ? error.code : (typeof error?.cause?.code === "string" ? error.cause.code : "");
  const stderr = typeof error?.stderr === "string" ? error.stderr : "";
  const message = `${error?.message ?? ""}\n${stderr}`.trim();
  const name = error?.name || error?.cause?.name || "";
  const timedOut = error?.killed === true || name === "TimeoutError" || name === "AbortError";
  return classifyFailure({
    status: Number.isInteger(error?.status) ? error.status : undefined,
    code,
    exitCode: typeof error?.code === "number" ? error.code : undefined,
    name,
    message,
    timedOut,
    contract: error?.contract,
    collector: error?.collector,
  });
}

export function defaultDelay(attempt) {
  const ms = Math.min(200, 40 * attempt);
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// Runs fn until it returns or the failure is not TEMPORARY. `retryCap` counts
// retries after the first attempt. The returned failure is the last one.
export async function callWithClassifiedRetry(fn, options = {}) {
  const cap = retryCap(options.retryCap);
  const delay = options.delay ?? defaultDelay;
  let last = null;
  for (let attempt = 0; attempt <= cap; attempt += 1) {
    try {
      const value = await fn(attempt);
      return { ok: true, value, attempts: attempt + 1, failure: null };
    } catch (error) {
      const failure = classifyThrown(error);
      last = { error, failure, attempts: attempt + 1 };
      if (failure.class !== FAILURE_CLASS.TEMPORARY || attempt >= cap) {
        return { ok: false, error, failure, attempts: attempt + 1 };
      }
      await delay(attempt + 1);
    }
  }
  return { ok: false, error: last?.error, failure: last?.failure, attempts: last?.attempts ?? 1 };
}

function hasPath(object, dotted) {
  let cur = object;
  for (const part of dotted.split(".")) {
    if (cur == null || typeof cur !== "object" || !Object.hasOwn(cur, part)) return false;
    cur = cur[part];
  }
  return cur !== undefined && cur !== null;
}

function readyPresent(item) {
  const conditions = item?.status?.conditions;
  return Array.isArray(conditions) && conditions.some((condition) => condition?.type === "Ready");
}

function contract(fields) {
  const collector = fields.collector || fields.kind || "";
  return pack(FAILURE_CLASS.CONTRACT_VIOLATION, {
    ...fields,
    collector,
    hint: fields.hint || FIXTURE_HINTS[collector] || FIXTURE_HINTS[fields.kind] || "",
    message: fields.message,
    check: fields.check,
  });
}

function labelOf(kind) {
  return LABELS[kind] || kind || "collector";
}

// Post-read checks. A non-empty metadata.continue is a partial list. A
// configured Kafka or KafkaConnect name with zero items and no API error is
// not a healthy cluster. Missing status fields are the corpus contract.
export function inspectCollectorList(list, options = {}) {
  const kind = options.kind || "";
  const name = typeof options.name === "string" ? options.name : "";
  const violations = [];
  // null, a string, a number or a bare array is not a list object. Reading it
  // as an empty list would report a healthy namespace with nothing in it.
  if (list == null || typeof list !== "object" || Array.isArray(list)) {
    return [contract({
      kind,
      collector: options.collector || kind,
      check: "list-shape",
      message: `CONTRACT_VIOLATION list-shape: ${labelOf(kind)} response is not a list object.`,
    })];
  }
  const token = list.metadata?.continue;
  if (typeof token === "string" && token.trim() !== "") {
    violations.push(contract({
      kind,
      collector: options.collector || kind,
      check: "pagination-continue",
      message: `CONTRACT_VIOLATION pagination-continue: ${labelOf(kind)} list has metadata.continue set, so this read is partial and is not a healthy cluster.`,
    }));
  }
  // A missing items key on a plain object is the empty list the summarizers
  // already used (`list?.items ?? []`). items set to something else is not a list.
  let items;
  if (list.items === undefined) items = [];
  else if (Array.isArray(list.items)) items = list.items;
  else {
    violations.push(contract({
      kind,
      collector: options.collector || kind,
      check: "list-shape",
      message: `CONTRACT_VIOLATION list-shape: ${labelOf(kind)} response items is not an array.`,
    }));
    return violations;
  }
  if (NAMED_KINDS.has(kind) && name !== "" && items.length === 0) {
    violations.push(contract({
      kind,
      collector: options.collector || kind,
      check: "named-resource-empty",
      message: `CONTRACT_VIOLATION named-resource-empty: configured ${labelOf(kind)} ${name} matched 0 items and the API reported no error.`,
    }));
  }
  const fields = options.fields || RESOURCE_FIELDS[kind];
  if (fields && items.length > 0) {
    for (const item of items) {
      const who = item?.metadata?.name || "(unnamed)";
      for (const field of fields) {
        const present = hasPath(item, field.path) || (field.alt ? hasPath(item, field.alt) : false);
        if (!present) {
          violations.push(contract({
            kind,
            collector: options.collector || kind,
            check: "missing-status-field",
            message: `CONTRACT_VIOLATION missing-status-field: ${labelOf(kind)} ${who} is missing ${field.path}.`,
          }));
          continue;
        }
        if (field.ready && !readyPresent(item)) {
          violations.push(contract({
            kind,
            collector: options.collector || kind,
            check: "missing-status-field",
            message: `CONTRACT_VIOLATION missing-status-field: ${labelOf(kind)} ${who} status.conditions has no Ready condition.`,
          }));
        }
      }
    }
  }
  return violations;
}

export function inspectRegistryBody(body, origin = "") {
  const where = origin ? `Schema Registry ${origin}` : "Schema Registry";
  if (!Array.isArray(body)) {
    return [contract({
      kind: "registry",
      collector: "registry",
      check: "registry-subject-list",
      message: `CONTRACT_VIOLATION registry-subject-list: ${where} response was not a subject list.`,
    })];
  }
  if (body.some((item) => typeof item !== "string")) {
    return [contract({
      kind: "registry",
      collector: "registry",
      check: "registry-subject-name",
      message: `CONTRACT_VIOLATION registry-subject-name: ${where} subject list contains a value that is not a string.`,
    })];
  }
  return [];
}

function sandboxRoot(env = process.env) {
  const raw = env?.KAFKA_SRE_SANDBOX_WORKDIR;
  if (typeof raw !== "string" || raw.trim() === "") return "";
  return path.resolve(raw);
}

function inside(parent, child) {
  const rel = path.relative(path.resolve(parent), path.resolve(child));
  return rel === "" || (!rel.startsWith("..") && !path.isAbsolute(rel));
}

// The packet directory. A sandbox workdir wins when the requested outbox sits
// outside it, so a rehearsal cannot write the packet into the real outbox.
export function packetDirectory(outbox, env = process.env) {
  const sandbox = sandboxRoot(env);
  const requested = outbox ? path.resolve(outbox) : (sandbox ? path.join(sandbox, "outbox") : path.resolve("outbox"));
  const base = sandbox && !inside(sandbox, requested) ? path.join(sandbox, "outbox") : requested;
  const dir = path.join(base, "failures");
  if (sandbox && !inside(sandbox, dir)) return path.join(sandbox, "outbox", "failures");
  return dir;
}

function scrubValue(value, depth = 0) {
  if (depth > 6) return "[redacted]";
  if (typeof value === "string") return scrubText(value).slice(0, 500);
  if (typeof value === "number" || typeof value === "boolean" || value == null) return value;
  if (Array.isArray(value)) return value.slice(0, 20).map((item) => scrubValue(item, depth + 1));
  if (typeof value === "object") {
    const out = {};
    for (const [key, child] of Object.entries(value).slice(0, 30)) {
      if (/token|password|secret|authorization|credential|kubeconfig/i.test(key)) out[key] = "[redacted]";
      else out[key] = scrubValue(child, depth + 1);
    }
    return out;
  }
  return scrubText(String(value)).slice(0, 200);
}

function packetBody(fields) {
  const collector = scrubText(String(fields.collector || fields.kind || "collector")).slice(0, 120);
  const check = scrubText(String(fields.check || "")).slice(0, 80);
  const message = scrubText(String(fields.message || "")).slice(0, 500);
  return {
    collector,
    class: FAILURE_CLASS.CONTRACT_VIOLATION,
    inputs: scrubValue(fields.inputs ?? {}),
    status: Number.isInteger(fields.status) ? fields.status : null,
    exitCode: Number.isInteger(fields.exitCode) ? fields.exitCode : null,
    check,
    hint: scrubText(String(fields.hint || FIXTURE_HINTS[fields.collector] || FIXTURE_HINTS[fields.kind] || "")).slice(0, 300),
    message,
    environment: scrubText(String(fields.environment || "")).slice(0, 80),
  };
}

function renderPacket(body) {
  const inputs = JSON.stringify(body.inputs, null, 2);
  return [
    "# Failure packet",
    "",
    `- Collector: ${body.collector}`,
    `- Class: ${body.class}`,
    `- Check: ${body.check}`,
    `- HTTP status: ${body.status == null ? "" : body.status}`,
    `- Exit code: ${body.exitCode == null ? "" : body.exitCode}`,
    `- Hint: ${body.hint}`,
    `- Environment: ${body.environment}`,
    "",
    "## Inputs",
    "",
    "```json",
    inputs,
    "```",
    "",
    "## Detail",
    "",
    body.message,
    "",
  ].join("\n");
}

function fileBase(body) {
  const slug = `${body.collector}-${body.check}`.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 60) || "failure";
  const id = createHash("sha256").update(`${body.collector}\n${body.check}\n${body.message}`).digest("hex").slice(0, 12);
  return `${slug}-${id}`;
}

export function shouldWritePacket(options = {}) {
  return Boolean(options.outbox || options.emitPacket || sandboxRoot(options.env));
}

// Writes the markdown and JSON packet after scrubbing. Returns null when the
// caller did not ask for a packet. Refuses a path that is not the failures
// directory, and never writes a .mjs file.
export async function writeFailurePacket(fields, options = {}) {
  if (fields?.class && fields.class !== FAILURE_CLASS.CONTRACT_VIOLATION) return null;
  if (!shouldWritePacket(options)) return null;
  const body = packetBody(fields);
  const dir = packetDirectory(options.outbox, options.env);
  if (path.basename(dir) !== "failures") throw new Error("failure packet directory must be named failures");
  const base = fileBase(body);
  const jsonPath = path.join(dir, `${base}.json`);
  const mdPath = path.join(dir, `${base}.md`);
  for (const file of [jsonPath, mdPath]) {
    if (!inside(dir, file)) throw new Error("failure packet path escaped its directory");
    if (file.endsWith(".mjs")) throw new Error("failure packet refuses to write harness source");
  }
  // Fields are already scrubbed. A second pass over the JSON text would
  // eat the quotes around a redacted value and leave the file unreadable.
  // The markdown is free text, so it is scrubbed again as a whole.
  const safeJson = `${JSON.stringify(body, null, 2)}\n`;
  const safeMd = scrubText(renderPacket(body));
  await mkdir(dir, { recursive: true });
  await writeFile(jsonPath, safeJson, "utf8");
  await writeFile(mdPath, safeMd.endsWith("\n") ? safeMd : `${safeMd}\n`, "utf8");
  let flag = null;
  if (options.memoryDir && typeof options.recordFlag === "function") {
    try {
      const detail = scrubText(`Packet ${mdPath}. Check ${body.check}. ${body.hint} ${body.message}`).slice(0, 1500);
      flag = await options.recordFlag({
        kind: "gap",
        title: scrubText(`Contract violation ${body.check}`).slice(0, 120) || "Contract violation",
        detail,
        environment: body.environment,
      });
    } catch {
      flag = null;
    }
  }
  return { jsonPath, mdPath, packet: body, flag };
}

export async function settleFailures(failures, options = {}) {
  const written = [];
  for (const failure of failures ?? []) {
    if (failure?.class !== FAILURE_CLASS.CONTRACT_VIOLATION) continue;
    const packet = await writeFailurePacket(failure, options);
    if (packet) written.push(packet);
  }
  return written;
}

// Pi's verifier tool wrapper. A thrown TEMPORARY error is retried up to the
// cap. NEEDS_HUMAN and BAD_ARGUMENTS return after one attempt. A returned
// CONTRACT_VIOLATION is not thrown again; the packet is written when asked.
export async function runPiTool(tool, fn, options = {}) {
  const cap = retryCap(options.retryCap);
  const delay = options.delay ?? defaultDelay;
  let last = null;
  for (let attempt = 0; attempt <= cap; attempt += 1) {
    try {
      const reply = await fn();
      if (reply?.failure?.class === FAILURE_CLASS.CONTRACT_VIOLATION && shouldWritePacket(options)) {
        const packets = await settleFailures([{ ...reply.failure, collector: reply.failure.collector || tool }], options);
        return packets.length ? { ...reply, packets } : reply;
      }
      return reply;
    } catch (error) {
      const failure = classifyThrown(error);
      last = { error, failure };
      if (failure.class !== FAILURE_CLASS.TEMPORARY || attempt >= cap) break;
      await delay(attempt + 1);
    }
  }
  const failure = { ...last.failure, collector: last.failure?.collector || tool };
  let packets = [];
  if (failure.class === FAILURE_CLASS.CONTRACT_VIOLATION && shouldWritePacket(options)) {
    packets = await settleFailures([failure], options);
  }
  return { ok: false, failure, packets, error: last.error };
}
