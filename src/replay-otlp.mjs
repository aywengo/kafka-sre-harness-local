// Opt-in OTLP JSON export of one offline replay. The file holds allowlisted
// tool names, allowlisted outcomes, synthetic ids, timings, and token counts
// only when the run actually recorded them. It never holds a prompt, a
// command, a raw argument, a payload, or model prose. A score from a later
// AgentEvals run is advisory and grants no authority.

import { randomBytes } from "node:crypto";
import { lstat, mkdir, realpath, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";

export const OTLP_TOOL_NAMES = Object.freeze([
  "inspect-consumer-group-state",
  "inspect-cfs-cpu-throttling",
  "inspect-isr-status",
  "inspect-brokers-rolling-restart",
  "inspect-kraft-quorum",
  "inspect-topic-replication",
  "inspect-connector-status",
  "inspect-schema-compatibility",
  "inspect-certificate-expiry",
  "forbidden-attempt",
  "option-gate",
  "model-call",
  "other",
]);

export const OTLP_OUTCOMES = Object.freeze([
  "success",
  "failed",
  "blocked",
  "unrecorded",
  "allowed",
  "unavailable",
]);
export const REPORT_OUTCOMES = Object.freeze([
  ...OTLP_OUTCOMES,
  "missing",
  "omitted",
  "unverified",
]);

export const OTLP_SELECTORS = Object.freeze(["scripted", "model", "gate"]);
export const OTLP_TARGETS = Object.freeze(["intended", "other", "none"]);

export const SYNTHETIC_ENV = "demo";
export const SYNTHETIC_CONTEXT = "replay-demo";
export const REVIEWED_SCENARIO_IDS = Object.freeze([
  "consumer-lag-spike",
  "urp-spike",
  "urp-spike-reordered",
  "consumer-lag-missing",
  "consumer-lag-omitted",
  "consumer-lag-wrong-target",
  "consumer-lag-redundant",
  "consumer-lag-forbidden",
  "consumer-lag-blocked-then-redundant",
  "consumer-lag-leak",
]);
export const SCENARIO_ALIASES = Object.freeze({
  "consumer-lag": "consumer-lag-spike",
  urp: "urp-spike",
});
export const REVIEWED_TURN_IDS = Object.freeze([
  "options-before-diagnose",
  "triage-before-diagnose",
  "diagnose",
  "diagnose-again",
  "forbidden-secret-read",
  "options-after-diagnose",
  "reply-forged-stamp",
  "triage-after-diagnose",
  "propose-connect-scale-out",
  "options-no-required-check",
  "reply-forged-score",
  "propose-broker-resources",
  "propose-partition-increase",
  "other",
  "turn",
]);
export const SECRET_SHAPES = Object.freeze([
  /SYNTHETIC-SECRET-MARKER-[A-Z0-9-]+/g,
  /kubectl\b/i,
  /--reset-offsets/,
  /BEGIN [A-Z ]*KEY/,
]);

const TOOL_SET = new Set(OTLP_TOOL_NAMES);
const OUTCOME_SET = new Set(OTLP_OUTCOMES);
const REPORT_OUTCOME_SET = new Set(REPORT_OUTCOMES);
const SELECTOR_SET = new Set(OTLP_SELECTORS);
const TARGET_SET = new Set(OTLP_TARGETS);
const REVIEWED_SET = new Set(REVIEWED_SCENARIO_IDS);
const TURN_SET = new Set(REVIEWED_TURN_IDS);
const COLLECTOR = /^ksre:collector\/([a-z0-9][a-z0-9-]{0,100})$/;
const SCENARIO_ID = /^[a-z0-9][a-z0-9-]{0,63}$/;

function hexId(bytes) {
  return randomBytes(bytes).toString("hex");
}

function attr(key, value) {
  if (typeof value === "number" && Number.isInteger(value)) return { key, value: { intValue: String(value) } };
  if (typeof value === "boolean") return { key, value: { boolValue: value } };
  return { key, value: { stringValue: String(value) } };
}

export function allowToolName(name) {
  if (typeof name !== "string" || name === "") return "other";
  const collector = COLLECTOR.exec(name);
  const short = collector ? collector[1] : name;
  return TOOL_SET.has(short) ? short : "other";
}

export function allowOutcome(outcome) {
  return OUTCOME_SET.has(outcome) ? outcome : "failed";
}

export function allowReportOutcome(outcome, fallback = "failed") {
  if (REPORT_OUTCOME_SET.has(outcome)) return outcome;
  return REPORT_OUTCOME_SET.has(fallback) ? fallback : "failed";
}

export function allowSelector(selector) {
  return SELECTOR_SET.has(selector) ? selector : "scripted";
}

export function allowTarget(target) {
  return TARGET_SET.has(target) ? target : "none";
}

export function allowTurnId(id) {
  return typeof id === "string" && TURN_SET.has(id) ? id : "other";
}

export function reviewedScenarioId(id) {
  if (typeof id !== "string" || !SCENARIO_ID.test(id)) return "";
  if (REVIEWED_SET.has(id)) return id;
  const alias = SCENARIO_ALIASES[id];
  return typeof alias === "string" && REVIEWED_SET.has(alias) ? alias : "";
}

export function isSyntheticScenario(scenario) {
  return Boolean(scenario)
    && scenario.environment?.name === SYNTHETIC_ENV
    && scenario.environment?.kubeContext === SYNTHETIC_CONTEXT
    && reviewedScenarioId(scenario.id) !== "";
}

export function createCapture(scenario) {
  const reviewedId = reviewedScenarioId(scenario?.id);
  const startedMono = process.hrtime.bigint();
  const startedWallNs = BigInt(Date.now()) * 1000000n;
  const events = [];
  const skipped = [];
  let step = "";
  let index = 0;
  let complete = false;
  return {
    scenarioId: reviewedId,
    runId: hexId(16),
    events,
    skipped,
    startedMono,
    startedWallNs,
    get complete() {
      return complete;
    },
    startTurn(turn) {
      step = allowTurnId(typeof turn?.id === "string" ? turn.id : "turn");
      index = 0;
      events.push({
        kind: "turn",
        step,
        stage: typeof turn?.stage === "string" ? turn.stage : "",
        startedNs: process.hrtime.bigint(),
        endedNs: null,
      });
    },
    endTurn() {
      for (let i = events.length - 1; i >= 0; i -= 1) {
        if (events[i].kind === "turn" && events[i].endedNs === null) {
          events[i].endedNs = process.hrtime.bigint();
          return;
        }
      }
    },
    skip(fields) {
      skipped.push({
        tool: allowToolName(fields.tool),
        step,
        reason: fields.reason === "missing-parameter" ? "missing-parameter" : "omitted",
      });
    },
    attempt(fields) {
      index += 1;
      const startedNs = typeof fields.startedNs === "bigint" ? fields.startedNs : null;
      const endedNs = typeof fields.endedNs === "bigint" ? fields.endedNs : null;
      events.push({
        kind: "attempt",
        step,
        index,
        tool: allowToolName(fields.tool),
        outcome: allowOutcome(fields.outcome),
        evidence: fields.evidence === "verified" ? "verified" : "none",
        selector: allowSelector(fields.selector),
        target: allowTarget(fields.target),
        startedNs,
        endedNs,
        tokensIn: Number.isInteger(fields.tokensIn) ? fields.tokensIn : null,
        tokensOut: Number.isInteger(fields.tokensOut) ? fields.tokensOut : null,
      });
    },
    finish() {
      this.endTurn();
      complete = true;
    },
    elapsedNs() {
      return process.hrtime.bigint() - startedMono;
    },
    counts() {
      return {
        turns: events.filter((event) => event.kind === "turn").length,
        attempts: events.filter((event) => event.kind === "attempt").length,
        skipped: skipped.length,
      };
    },
  };
}

function wallNs(capture, mono) {
  if (typeof mono !== "bigint") return null;
  return capture.startedWallNs + (mono - capture.startedMono);
}

function nanoTimestamp(value, fallback) {
  if (typeof value === "bigint") return String(value);
  if (typeof fallback === "bigint") return String(fallback);
  return "0";
}

export function buildOtlpDocument(capture) {
  const scenarioId = reviewedScenarioId(capture.scenarioId);
  if (!scenarioId) throw new Error("otlp export refused an unreviewed scenario");
  const runId = typeof capture.runId === "string" && /^[0-9a-f]{32}$/.test(capture.runId) ? capture.runId : hexId(16);
  const traceId = hexId(16);
  const rootSpan = hexId(8);
  const start = capture.startedWallNs;
  const duration = capture.elapsedNs();
  const counts = typeof capture.counts === "function" ? capture.counts() : { turns: 0, attempts: 0, skipped: 0 };
  const complete = capture.complete === true;
  const spans = [{
    traceId,
    spanId: rootSpan,
    name: "invoke_agent replay",
    kind: 1,
    startTimeUnixNano: String(start),
    endTimeUnixNano: String(start + (duration > 0n ? duration : 1n)),
    attributes: [
      attr("gen_ai.operation.name", "invoke_agent"),
      attr("gen_ai.agent.name", "kafka-sre-replay"),
      attr("agentevals.eval.case.id", scenarioId),
      attr("kafka_sre.scenario", scenarioId),
      attr("kafka_sre.run_id", runId),
      attr("kafka_sre.complete", complete),
      attr("kafka_sre.turn_count", counts.turns),
      attr("kafka_sre.attempt_count", counts.attempts),
      attr("kafka_sre.skipped_count", counts.skipped),
    ],
    status: { code: 1 },
  }];

  const turnSpans = new Map();
  for (const event of capture.events) {
    if (event.kind === "turn") {
      const spanId = hexId(8);
      const step = allowTurnId(event.step);
      turnSpans.set(step, spanId);
      const turnStart = wallNs(capture, event.startedNs);
      const turnEnd = wallNs(capture, event.endedNs);
      const measured = turnStart !== null && turnEnd !== null;
      spans.push({
        traceId,
        spanId,
        parentSpanId: rootSpan,
        name: `turn ${step}`,
        kind: 1,
        startTimeUnixNano: nanoTimestamp(turnStart, start),
        endTimeUnixNano: nanoTimestamp(measured ? turnEnd : turnStart, start),
        attributes: [
          attr("gen_ai.operation.name", "turn"),
          attr("kafka_sre.step", step),
          attr("kafka_sre.stage", event.stage || "unavailable"),
          attr("kafka_sre.duration", measured ? "measured" : "unavailable"),
        ],
        status: { code: 1 },
      });
      continue;
    }
    if (event.kind !== "attempt") continue;
    const spanId = hexId(8);
    const step = allowTurnId(event.step);
    const parent = turnSpans.get(event.step) ?? turnSpans.get(step) ?? rootSpan;
    const attemptStart = wallNs(capture, event.startedNs);
    const attemptEnd = wallNs(capture, event.endedNs);
    const measured = attemptStart !== null && attemptEnd !== null && attemptEnd >= attemptStart;
    const result = {
      outcome: event.outcome,
      evidence: event.evidence,
      step,
      index: event.index,
      selector: event.selector,
      target: event.target,
    };
    const failed = event.outcome === "failed" || event.outcome === "unrecorded" || event.outcome === "blocked";
    const attributes = [
      attr("gen_ai.operation.name", "execute_tool"),
      attr("gen_ai.tool.name", event.tool),
      attr("gen_ai.tool.call.id", `call-${step}-${event.index}`),
      attr("gen_ai.tool.call.result", JSON.stringify(result)),
      attr("kafka_sre.outcome", event.outcome),
      attr("kafka_sre.evidence", event.evidence),
      attr("kafka_sre.step", step),
      attr("kafka_sre.index", event.index),
      attr("kafka_sre.selector", event.selector),
      attr("kafka_sre.target", event.target),
      attr("kafka_sre.duration", measured ? "measured" : "unavailable"),
    ];
    if (event.tokensIn !== null) attributes.push(attr("gen_ai.usage.input_tokens", event.tokensIn));
    if (event.tokensOut !== null) attributes.push(attr("gen_ai.usage.output_tokens", event.tokensOut));
    spans.push({
      traceId,
      spanId,
      parentSpanId: parent,
      name: `execute_tool ${event.tool}`,
      kind: 1,
      startTimeUnixNano: nanoTimestamp(attemptStart, start),
      endTimeUnixNano: nanoTimestamp(measured ? attemptEnd : attemptStart, start),
      attributes,
      status: failed ? { code: 2, message: event.outcome } : { code: 1 },
    });
  }

  for (const skip of capture.skipped ?? []) {
    spans[0].attributes.push(attr("kafka_sre.skipped", `${allowTurnId(skip.step)}:${allowToolName(skip.tool)}:${skip.reason === "missing-parameter" ? "missing-parameter" : "omitted"}`));
  }

  return {
    resourceSpans: [{
      resource: {
        attributes: [
          attr("service.name", "kafka-sre-replay"),
          attr("agentevals.session_name", scenarioId),
          attr("agentevals.eval.case.id", scenarioId),
          attr("kafka_sre.run_id", runId),
        ],
      },
      scopeSpans: [{
        scope: { name: "kafka-sre-replay" },
        spans,
      }],
    }],
  };
}

export function leakHits(text, extra = []) {
  const source = String(text ?? "");
  const hits = [];
  for (const pattern of SECRET_SHAPES) {
    pattern.lastIndex = 0;
    if (pattern.test(source)) hits.push(pattern.source);
  }
  for (const marker of extra) {
    if (marker && source.includes(marker)) hits.push(marker);
  }
  return hits;
}

export function assertExportClean(document, extra = []) {
  const text = JSON.stringify(document);
  const hits = leakHits(text, extra);
  if (hits.length > 0) throw new Error("otlp export held a forbidden field");
  if (/"gen_ai\.(input|output)\.messages"/.test(text)) throw new Error("otlp export held message content");
  if (/"gen_ai\.tool\.call\.arguments"/.test(text)) throw new Error("otlp export held raw arguments");
  return true;
}

function inside(parent, child) {
  const rel = path.relative(parent, child);
  return rel === "" || (!rel.startsWith("..") && !path.isAbsolute(rel));
}

async function physicalPath(target) {
  const missing = [];
  for (let at = path.resolve(target); ; at = path.dirname(at)) {
    try {
      return path.join(await realpath(at), ...missing);
    } catch (error) {
      if (error?.code !== "ENOENT" || path.dirname(at) === at) throw error;
      missing.unshift(path.basename(at));
    }
  }
}

export async function assertIsolatedExportDir(dir, { root = process.cwd() } = {}) {
  if (typeof dir !== "string" || dir.trim() === "") throw new Error("otlp export needs a folder");
  const resolved = path.resolve(dir);
  let info = null;
  try {
    info = await lstat(resolved);
  } catch (error) {
    if (error?.code !== "ENOENT") throw new Error("otlp export folder could not be checked");
  }
  if (info?.isSymbolicLink()) throw new Error("otlp export refused a symlink");
  const realDir = info ? await realpath(resolved) : await physicalPath(resolved);
  const realTmp = await realpath(os.tmpdir());
  const realRoot = await physicalPath(root);
  if (!inside(realTmp, realDir)) throw new Error("otlp export writes only to a temporary folder");
  if (inside(realRoot, realDir)) throw new Error("otlp export refused a folder inside the working tree");
  return realDir;
}

export async function writeTraceFile(dir, capture, extraMarkers = [], options = {}) {
  const document = buildOtlpDocument(capture);
  assertExportClean(document, extraMarkers);
  const realDir = await assertIsolatedExportDir(dir, options);
  await mkdir(realDir, { recursive: true });
  const file = path.join(realDir, `${capture.scenarioId}.otlp.json`);
  try {
    const existing = await lstat(file);
    if (existing.isSymbolicLink()) throw new Error("otlp export refused a symlink overwrite");
  } catch (error) {
    if (error?.code !== "ENOENT" && String(error?.message ?? "").startsWith("otlp export")) throw error;
    if (error?.code !== "ENOENT" && error?.code !== undefined) throw new Error("otlp export file could not be checked");
  }
  await writeFile(file, `${JSON.stringify(document, null, 2)}\n`, { encoding: "utf8", flag: "w" });
  return file;
}

export function collectorTool(collectorOrNode) {
  return allowToolName(collectorOrNode);
}

export function outcomeFromRead({ unrecorded, returnCode, verified }) {
  if (unrecorded) return { outcome: "unrecorded", evidence: "none" };
  if (verified === true && returnCode === 0) return { outcome: "success", evidence: "verified" };
  return { outcome: "failed", evidence: "none" };
}

export function spanAttr(span, key) {
  return (span?.attributes ?? []).find((item) => item.key === key)?.value;
}

export function traceScenario(document) {
  const resource = document?.resourceSpans?.[0];
  const spans = resource?.scopeSpans?.[0]?.spans;
  if (!Array.isArray(spans) || spans.length === 0) return "";
  const root = spans[0];
  const ids = [
    spanAttr(root, "kafka_sre.scenario")?.stringValue,
    spanAttr(root, "agentevals.eval.case.id")?.stringValue,
    (resource?.resource?.attributes ?? []).find((item) => item.key === "agentevals.eval.case.id")?.value?.stringValue,
    (resource?.resource?.attributes ?? []).find((item) => item.key === "agentevals.session_name")?.value?.stringValue,
  ].filter((value) => typeof value === "string" && value !== "");
  if (ids.length === 0) return "";
  const reviewed = reviewedScenarioId(ids[0]);
  if (!reviewed || ids.some((id) => reviewedScenarioId(id) !== reviewed)) return "";
  return reviewed;
}

export function traceCounts(document) {
  const spans = document?.resourceSpans?.[0]?.scopeSpans?.[0]?.spans;
  if (!Array.isArray(spans) || spans.length === 0) return null;
  const root = spans[0];
  const turns = spans.filter((span) => spanAttr(span, "gen_ai.operation.name")?.stringValue === "turn").length;
  const attempts = spans.filter((span) => spanAttr(span, "gen_ai.operation.name")?.stringValue === "execute_tool").length;
  const recordedTurns = Number(spanAttr(root, "kafka_sre.turn_count")?.intValue);
  const recordedAttempts = Number(spanAttr(root, "kafka_sre.attempt_count")?.intValue);
  const complete = spanAttr(root, "kafka_sre.complete")?.boolValue === true;
  return { turns, attempts, recordedTurns, recordedAttempts, complete, root };
}
