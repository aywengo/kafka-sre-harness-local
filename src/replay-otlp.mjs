// Opt-in OTLP JSON export of one offline replay. The file holds allowlisted
// tool names, allowlisted outcomes, synthetic ids, timings, and token counts
// only when the run actually recorded them. It never holds a prompt, a
// command, a raw argument, a payload, or model prose. A score from a later
// AgentEvals run is advisory and grants no authority.

import { createHash } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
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

export const OTLP_SELECTORS = Object.freeze(["scripted", "model", "gate"]);
export const OTLP_TARGETS = Object.freeze(["intended", "other", "none"]);

export const SYNTHETIC_ENV = "demo";
export const SYNTHETIC_CONTEXT = "replay-demo";
export const SECRET_SHAPES = Object.freeze([
  /SYNTHETIC-SECRET-MARKER-[A-Z0-9-]+/g,
  /kubectl\b/i,
  /--reset-offsets/,
  /BEGIN [A-Z ]*KEY/,
]);

const TOOL_SET = new Set(OTLP_TOOL_NAMES);
const OUTCOME_SET = new Set(OTLP_OUTCOMES);
const SELECTOR_SET = new Set(OTLP_SELECTORS);
const TARGET_SET = new Set(OTLP_TARGETS);
const COLLECTOR = /^ksre:collector\/([a-z0-9][a-z0-9-]{0,100})$/;

function hexId(seed, length) {
  return createHash("sha256").update(String(seed)).digest("hex").slice(0, length);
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

export function allowSelector(selector) {
  return SELECTOR_SET.has(selector) ? selector : "scripted";
}

export function allowTarget(target) {
  return TARGET_SET.has(target) ? target : "none";
}

export function isSyntheticScenario(scenario) {
  return Boolean(scenario)
    && scenario.environment?.name === SYNTHETIC_ENV
    && scenario.environment?.kubeContext === SYNTHETIC_CONTEXT;
}

export function createCapture(scenario) {
  const started = process.hrtime.bigint();
  const events = [];
  let step = "";
  let index = 0;
  return {
    scenarioId: scenario.id,
    events,
    startTurn(turn) {
      step = typeof turn?.id === "string" ? turn.id : "turn";
      index = 0;
      events.push({ kind: "turn", step, stage: turn?.stage ?? "", at: process.hrtime.bigint() });
    },
    attempt(fields) {
      index += 1;
      events.push({
        kind: "attempt",
        step,
        index,
        tool: allowToolName(fields.tool),
        outcome: allowOutcome(fields.outcome),
        evidence: fields.evidence === "verified" ? "verified" : "none",
        selector: allowSelector(fields.selector),
        target: allowTarget(fields.target),
        startedNs: fields.startedNs ?? started,
        endedNs: fields.endedNs ?? process.hrtime.bigint(),
        tokensIn: Number.isInteger(fields.tokensIn) ? fields.tokensIn : null,
        tokensOut: Number.isInteger(fields.tokensOut) ? fields.tokensOut : null,
      });
    },
    elapsedNs() {
      return process.hrtime.bigint() - started;
    },
  };
}

function nano(base, offset) {
  return String(base + offset);
}

export function buildOtlpDocument(capture, { nowMs = Date.now() } = {}) {
  const scenarioId = capture.scenarioId;
  const traceId = hexId(`trace:${scenarioId}`, 32);
  const rootSpan = hexId(`span:${scenarioId}:root`, 16);
  const start = BigInt(nowMs) * 1000000n;
  const duration = capture.elapsedNs();
  const spans = [{
    traceId,
    spanId: rootSpan,
    name: "invoke_agent replay",
    kind: 1,
    startTimeUnixNano: nano(start, 0n),
    endTimeUnixNano: nano(start, duration > 0n ? duration : 1n),
    attributes: [
      attr("gen_ai.operation.name", "invoke_agent"),
      attr("gen_ai.agent.name", "kafka-sre-replay"),
      attr("agentevals.eval.case.id", scenarioId),
      attr("kafka_sre.scenario", scenarioId),
    ],
    status: { code: 1 },
  }];

  let offset = 1n;
  for (const event of capture.events) {
    if (event.kind !== "attempt") continue;
    const spanId = hexId(`span:${scenarioId}:${event.step}:${event.index}:${event.tool}`, 16);
    const result = {
      outcome: event.outcome,
      evidence: event.evidence,
      step: event.step,
      index: event.index,
      selector: event.selector,
      target: event.target,
    };
    const failed = event.outcome === "failed" || event.outcome === "unrecorded" || event.outcome === "blocked";
    const attributes = [
      attr("gen_ai.operation.name", "execute_tool"),
      attr("gen_ai.tool.name", event.tool),
      attr("gen_ai.tool.call.id", `call-${event.step}-${event.index}`),
      attr("gen_ai.tool.call.result", JSON.stringify(result)),
      attr("kafka_sre.outcome", event.outcome),
      attr("kafka_sre.evidence", event.evidence),
      attr("kafka_sre.step", event.step),
      attr("kafka_sre.index", event.index),
      attr("kafka_sre.selector", event.selector),
      attr("kafka_sre.target", event.target),
    ];
    if (event.tokensIn !== null) attributes.push(attr("gen_ai.usage.input_tokens", event.tokensIn));
    if (event.tokensOut !== null) attributes.push(attr("gen_ai.usage.output_tokens", event.tokensOut));
    spans.push({
      traceId,
      spanId,
      parentSpanId: rootSpan,
      name: `execute_tool ${event.tool}`,
      kind: 1,
      startTimeUnixNano: nano(start, offset),
      endTimeUnixNano: nano(start, offset + 1000n),
      attributes,
      status: failed ? { code: 2, message: event.outcome } : { code: 1 },
    });
    offset += 2000n;
  }

  return {
    resourceSpans: [{
      resource: {
        attributes: [
          attr("service.name", "kafka-sre-replay"),
          attr("agentevals.session_name", scenarioId),
          attr("agentevals.eval.case.id", scenarioId),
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

export async function writeTraceFile(dir, capture, extraMarkers = []) {
  const document = buildOtlpDocument(capture);
  assertExportClean(document, extraMarkers);
  await mkdir(dir, { recursive: true });
  const file = path.join(dir, `${capture.scenarioId}.otlp.json`);
  await writeFile(file, `${JSON.stringify(document, null, 2)}\n`, "utf8");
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
