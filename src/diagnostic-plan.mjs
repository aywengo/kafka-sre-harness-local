import { holdsBrokerReceipt, SOURCE as BROKER_SOURCE } from "./broker-receipt.mjs";
// Read-only guarded diagnostic chains. A plan is a small tree of literal read
// commands (an Executable Decision Graph). After each step the harness looks at
// the scrubbed receipt of that step, and when exactly one successor's guard
// holds it runs that successor itself, with no model round-trip in between.
//
// Nothing here can change a cluster. Before every node runs, the write gate must
// answer read and allow, and for a shell command the verifier must answer pass.
// Any other answer stops the plan and runs nothing. Arguments are literal: a
// plan never carries a template, and a receipt is never put into a command.
// No npm dependency, no model call, and no rewriting of a plan or a prompt.

import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { mkdir, open } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  CORRELATION_ID,
  acceptId,
  decisionFields,
  failedReviewFields,
  hashRequest,
  hashToolCall,
  newCorrelationId,
  recordAudit,
  resolveAuditDir,
  reviewFields,
  serviceFields,
} from "./audit.mjs";
import { enforceShell, enforceTool } from "./environments.mjs";
import { abstentionLine, planChecks } from "./evidence.mjs";
import { FAILURE_CLASS, classifyFailure, classifyThrown } from "./failure-classifier.mjs";
import { verifyMcpRegistration } from "./gate-hook.mjs";
import { ONTOLOGY_PIN } from "./ontology-pin.mjs";
import { gatedCommands, tokenize } from "./policy.mjs";
import { matchRunbooks } from "./runbooks.mjs";
import { scrubText } from "./scrub.mjs";
import { VERIFIER_COMMIT, callVerifier, canonicalJson } from "./verifier.mjs";
import { verifyGatedCommand } from "./verifier-execution.mjs";

const HARNESS_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

export const DIAGNOSTIC_PLAN_TAG = "DIAGNOSTIC_PLAN";
export const SUBSTITUTION_SCHEMA = "certified-native-substitution/v1";

// The bounds of one plan. A caller may lower a bound and can never raise one.
export const DEFAULT_DIAGNOSTIC_LIMITS = Object.freeze({
  maxNodes: 8,
  maxSteps: 6,
  maxReceiptBytes: 16384,
  maxTotalPublicBytes: 65536,
  maxCommandLength: 512,
  maxPlanTextBytes: 16384,
});

export const GUARD_KEYS = Object.freeze(["return_code", "stdout_contains", "stdout_equals", "stderr_empty", "json_equals"]);
export const PLAN_SOURCES = Object.freeze(["runbook", "ontology", "model", "harness"]);
export const STOP_REASONS = Object.freeze([
  "completed", "guard-miss", "ambiguous-branch", "step-cap", "byte-cap", "failure",
  "safety-abort", "verifier-abort", "contract-violation",
]);

const NODE_ID = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
const NODE_KEYS = new Set(["id", "after", "command", "tool", "guard"]);
const PLAN_KEYS = new Set(["nodes"]);
const TOOL_KEYS = new Set(["name", "arguments"]);
const TOOL_NAME = /^mcp__[A-Za-z0-9_-]+__[A-Za-z0-9_.-]+$/;
const GATED_PROGRAM = /^(?:kubectl|oc|helm|kafka-[a-z0-9][a-z0-9.-]*)$/;
const FORBIDDEN_SEGMENTS = new Set(["__proto__", "constructor", "prototype"]);
const PATH_SEGMENT = /^[A-Za-z0-9_-]{1,64}$/;
const MAX_GUARD_TEXT = 1024;
const MAX_JSON_PATH = 256;
const MAX_DEPTH = 8;
const MAX_TOOL_ARGUMENT_BYTES = 4096;
const MAX_RECORD_BYTES = 16384;
const AUDIT_TIMEOUT_MS = 2000;
const DEFAULT_COMMAND_TIMEOUT_MS = 20000;
const MAX_COMMAND_TIMEOUT_MS = 120000;
const MAX_CHILD_BUFFER = 1048576;
const SYMPTOM = /^ksre:symptom\/[a-z0-9][a-z0-9-]{0,100}$/;

function plain(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

function violation(code, reason) {
  return { ok: false, failureClass: FAILURE_CLASS.CONTRACT_VIOLATION, code, reason };
}

// Each bound is a whole number from 1 to its default.
export function resolveLimits(limits) {
  const given = plain(limits) ? limits : {};
  const out = {};
  for (const [key, max] of Object.entries(DEFAULT_DIAGNOSTIC_LIMITS)) {
    const value = given[key];
    out[key] = Number.isInteger(value) && value >= 1 ? Math.min(value, max) : max;
  }
  return out;
}

function bytes(text) {
  return Buffer.byteLength(String(text ?? ""), "utf8");
}

// ---- literal arguments ------------------------------------------------------------------------------

const TEMPLATE = /\$\{|\{\{|\$\(|`/;
const CONTROL = new RegExp("[\\u0000-\\u001f\\u007f-\\u009f\\u2028\\u2029]");

// What stops a string from being a literal argument, as { code, reason }, or null.
function literalProblem(text, what) {
  if (TEMPLATE.test(text)) {
    return { code: "template-injection", reason: `${what} holds a template or substitution marker. Arguments are literal: a plan carries no placeholder and no receipt text.` };
  }
  if (CONTROL.test(text)) {
    return { code: "non-literal-argument", reason: `${what} holds a line break or a control character. Arguments are one literal line.` };
  }
  return null;
}

function argumentProblem(value, what, depth = 0) {
  if (depth > MAX_DEPTH) return { code: "non-literal-argument", reason: `${what} is nested too deeply to check.` };
  if (value === null || typeof value === "boolean") return null;
  if (typeof value === "number") return Number.isFinite(value) ? null : { code: "non-literal-argument", reason: `${what} holds a number that is not finite.` };
  if (typeof value === "string") return literalProblem(value, what);
  if (Array.isArray(value)) {
    for (const item of value) {
      const found = argumentProblem(item, what, depth + 1);
      if (found) return found;
    }
    return null;
  }
  if (plain(value)) {
    for (const [key, item] of Object.entries(value)) {
      if (FORBIDDEN_SEGMENTS.has(key)) return { code: "non-literal-argument", reason: `${what} uses the reserved key ${key}.` };
      const found = literalProblem(key, `${what} (a key)`) ?? argumentProblem(item, what, depth + 1);
      if (found) return found;
    }
    return null;
  }
  return { code: "non-literal-argument", reason: `${what} holds a value that is not JSON.` };
}

// ---- guards -----------------------------------------------------------------------------------------

function jsonValueOk(value, depth = 0) {
  if (depth > MAX_DEPTH) return false;
  if (value === null || typeof value === "boolean" || typeof value === "string") return true;
  if (typeof value === "number") return Number.isFinite(value);
  if (Array.isArray(value)) return value.every((item) => jsonValueOk(item, depth + 1));
  if (plain(value)) {
    return Object.entries(value).every(([key, item]) => !FORBIDDEN_SEGMENTS.has(key) && jsonValueOk(item, depth + 1));
  }
  return false;
}

// The segments of a json_equals path, or null when the path is not one.
function pathSegments(value) {
  if (typeof value !== "string" || value === "" || value.length > MAX_JSON_PATH) return null;
  const parts = value.split(".");
  if (parts.length > 16) return null;
  for (const part of parts) {
    if (!PATH_SEGMENT.test(part) || FORBIDDEN_SEGMENTS.has(part)) return null;
  }
  return parts;
}

function guardProblem(guard, id) {
  if (!plain(guard)) return { code: "guard-shape", reason: `Node ${id} needs a guard object over its predecessor's receipt.` };
  const keys = Object.keys(guard);
  if (keys.length === 0) return { code: "guard-empty", reason: `Node ${id} has a guard with no condition.` };
  for (const key of keys) {
    if (!GUARD_KEYS.includes(key)) return { code: "unknown-guard-key", reason: `Node ${id} uses a guard key that is not one of ${GUARD_KEYS.join(", ")}.` };
  }
  if (Object.hasOwn(guard, "return_code") && !Number.isInteger(guard.return_code)) {
    return { code: "guard-value", reason: `Node ${id}: return_code is a whole number.` };
  }
  for (const key of ["stdout_contains", "stdout_equals"]) {
    if (!Object.hasOwn(guard, key)) continue;
    if (typeof guard[key] !== "string" || guard[key].length > MAX_GUARD_TEXT) return { code: "guard-value", reason: `Node ${id}: ${key} is text of at most ${MAX_GUARD_TEXT} characters.` };
  }
  if (Object.hasOwn(guard, "stdout_contains") && guard.stdout_contains === "") {
    return { code: "guard-value", reason: `Node ${id}: stdout_contains is not empty.` };
  }
  if (Object.hasOwn(guard, "stderr_empty") && typeof guard.stderr_empty !== "boolean") {
    return { code: "guard-value", reason: `Node ${id}: stderr_empty is true or false.` };
  }
  if (Object.hasOwn(guard, "json_equals")) {
    const rule = guard.json_equals;
    if (!plain(rule) || Object.keys(rule).some((key) => key !== "path" && key !== "value") || !Object.hasOwn(rule, "value")) {
      return { code: "guard-value", reason: `Node ${id}: json_equals is { path, value }.` };
    }
    if (!pathSegments(rule.path)) return { code: "guard-path", reason: `Node ${id}: json_equals.path is dotted names, and never __proto__, constructor or prototype.` };
    if (!jsonValueOk(rule.value)) return { code: "guard-value", reason: `Node ${id}: json_equals.value is a JSON value.` };
  }
  return null;
}

function normalGuard(guard) {
  const out = {};
  for (const key of GUARD_KEYS) {
    if (!Object.hasOwn(guard, key)) continue;
    out[key] = key === "json_equals" ? { path: guard.json_equals.path, value: guard.json_equals.value } : guard[key];
  }
  return out;
}

// True when every condition of the guard holds for the receipt. The receipt is
// the scrubbed one. A guard that is not a guard, or a key it does not know, is false.
export function evaluateGuard(guard, receipt) {
  if (!plain(guard) || !plain(receipt)) return false;
  const keys = Object.keys(guard);
  if (keys.length === 0) return false;
  const stdout = typeof receipt.stdout === "string" ? receipt.stdout : "";
  const stderr = typeof receipt.stderr === "string" ? receipt.stderr : "";
  for (const key of keys) {
    const want = guard[key];
    if (key === "return_code") {
      if (!Number.isInteger(want) || receipt.return_code !== want) return false;
    } else if (key === "stdout_contains") {
      if (typeof want !== "string" || want === "" || !stdout.includes(want)) return false;
    } else if (key === "stdout_equals") {
      if (typeof want !== "string" || stdout.trim() !== want.trim()) return false;
    } else if (key === "stderr_empty") {
      if (typeof want !== "boolean" || (stderr.trim() === "") !== want) return false;
    } else if (key === "json_equals") {
      if (!jsonEquals(want, stdout)) return false;
    } else {
      return false;
    }
  }
  return true;
}

function jsonEquals(rule, stdout) {
  if (!plain(rule) || !Object.hasOwn(rule, "value")) return false;
  const parts = pathSegments(rule.path);
  if (!parts || !jsonValueOk(rule.value)) return false;
  let current;
  try {
    current = JSON.parse(stdout);
  } catch {
    return false;
  }
  for (const part of parts) {
    if (Array.isArray(current)) {
      if (!/^(?:0|[1-9][0-9]*)$/.test(part) || Number(part) >= current.length) return false;
      current = current[Number(part)];
    } else if (plain(current) && Object.hasOwn(current, part)) {
      current = current[part];
    } else {
      return false;
    }
  }
  if (current === undefined) return false;
  return canonicalJson(current) === canonicalJson(rule.value);
}

// ---- the plan ---------------------------------------------------------------------------------------

function nodeAction(node, id, limits) {
  const hasCommand = Object.hasOwn(node, "command") && node.command !== undefined && node.command !== null;
  const hasTool = Object.hasOwn(node, "tool") && node.tool !== undefined && node.tool !== null;
  if (hasCommand === hasTool) return { problem: { code: "action-shape", reason: `Node ${id} needs exactly one of command and tool.` } };
  if (hasCommand) {
    if (typeof node.command !== "string" || node.command.trim() === "") return { problem: { code: "action-shape", reason: `Node ${id}: command is a line of text.` } };
    if (node.command.length > limits.maxCommandLength) return { problem: { code: "command-too-long", reason: `Node ${id}: command is longer than ${limits.maxCommandLength} characters.` } };
    const found = literalProblem(node.command, `The command of node ${id}`);
    if (found) return { problem: found };
    return { kind: "command", command: node.command.trim() };
  }
  const tool = node.tool;
  if (!plain(tool) || Object.keys(tool).some((key) => !TOOL_KEYS.has(key))) return { problem: { code: "action-shape", reason: `Node ${id}: tool is { name, arguments }.` } };
  if (typeof tool.name !== "string") return { problem: { code: "action-shape", reason: `Node ${id}: tool.name is text.` } };
  const named = literalProblem(tool.name, `The tool name of node ${id}`);
  if (named) return { problem: named };
  if (!TOOL_NAME.test(tool.name) || tool.name.length > 200) return { problem: { code: "tool-name", reason: `Node ${id}: only an MCP read tool named mcp__server__tool can be planned.` } };
  const args = tool.arguments === undefined ? {} : tool.arguments;
  if (!plain(args)) return { problem: { code: "action-shape", reason: `Node ${id}: tool.arguments is an object.` } };
  const found = argumentProblem(args, `An argument of node ${id}`);
  if (found) return { problem: found };
  if (bytes(canonicalJson(args)) > MAX_TOOL_ARGUMENT_BYTES) return { problem: { code: "arguments-too-long", reason: `Node ${id}: the tool arguments are longer than ${MAX_TOOL_ARGUMENT_BYTES} bytes.` } };
  return { kind: "tool", tool: { name: tool.name, arguments: args } };
}

// A plan is { nodes: [{ id, after, command | tool, guard }] }. The result is
// { ok: true, plan, planHash, root, children } with the plan normalized, or
// { ok: false, failureClass: "CONTRACT_VIOLATION", code, reason }. Never throws.
export function validateDiagnosticPlan(plan, limits) {
  try {
    return validate(plan, resolveLimits(limits));
  } catch {
    return violation("plan-unreadable", "The plan could not be read.");
  }
}

function validate(plan, limits) {
  if (!plain(plan)) return violation("plan-shape", "A plan is an object with a nodes list.");
  for (const key of Object.keys(plan)) {
    if (!PLAN_KEYS.has(key)) return violation("unknown-plan-key", "A plan holds nodes and nothing else.");
  }
  const raw = plan.nodes;
  if (!Array.isArray(raw) || raw.length === 0) return violation("plan-shape", "A plan needs at least one node.");
  if (raw.length > limits.maxNodes) return violation("too-many-nodes", `A plan holds at most ${limits.maxNodes} nodes.`);

  const nodes = [];
  const byId = new Map();
  for (const [index, node] of raw.entries()) {
    if (!plain(node)) return violation("node-shape", `Node ${index + 1} is not an object.`);
    if (typeof node.id !== "string" || !NODE_ID.test(node.id)) return violation("node-id", `Node ${index + 1} needs an id of letters, digits, dots, dashes and underscores.`);
    const id = node.id;
    for (const key of Object.keys(node)) {
      if (!NODE_KEYS.has(key)) return violation("unknown-node-key", `Node ${id} holds a key that is not one of id, after, command, tool, guard.`);
    }
    if (byId.has(id)) return violation("duplicate-id", `Node id ${id} is used twice.`);
    const after = node.after === undefined ? null : node.after;
    if (after !== null && (typeof after !== "string" || !NODE_ID.test(after))) return violation("predecessor-shape", `Node ${id}: after is null or the id of another node.`);
    if (after === id) return violation("self-loop", `Node ${id} names itself as its predecessor.`);
    const action = nodeAction(node, id, limits);
    if (action.problem) return violation(action.problem.code, action.problem.reason);
    const guard = node.guard === undefined ? null : node.guard;
    if (after === null) {
      if (guard !== null) return violation("root-guard", `Node ${id} is the root and takes no guard.`);
    } else {
      const found = guardProblem(guard, id);
      if (found) return violation(found.code, found.reason);
    }
    const normal = {
      id,
      after,
      command: action.kind === "command" ? action.command : null,
      tool: action.kind === "tool" ? action.tool : null,
      guard: guard === null ? null : normalGuard(guard),
    };
    nodes.push(normal);
    byId.set(id, normal);
  }

  for (const node of nodes) {
    if (node.after !== null && !byId.has(node.after)) return violation("unknown-predecessor", `Node ${node.id} follows ${node.after}, which is not a node of the plan.`);
  }
  const roots = nodes.filter((node) => node.after === null);
  if (roots.length === 0) return violation("missing-root", "A plan needs one root node, with after set to null.");
  if (roots.length > 1) return violation("multiple-roots", "A plan has one root node.");

  const children = new Map(nodes.map((node) => [node.id, []]));
  for (const node of nodes) {
    if (node.after !== null) children.get(node.after).push(node.id);
  }
  // Three colours: 0 not seen, 1 on the current path, 2 done. An edge to a node
  // on the current path closes a cycle.
  const colour = new Map(nodes.map((node) => [node.id, 0]));
  for (const start of nodes) {
    if (colour.get(start.id) !== 0) continue;
    const stack = [{ id: start.id, next: 0 }];
    colour.set(start.id, 1);
    while (stack.length) {
      const top = stack[stack.length - 1];
      const list = children.get(top.id);
      if (top.next >= list.length) {
        colour.set(top.id, 2);
        stack.pop();
        continue;
      }
      const child = list[top.next];
      top.next += 1;
      if (colour.get(child) === 1) return violation("cycle", `The plan loops back to node ${child}.`);
      if (colour.get(child) === 0) {
        colour.set(child, 1);
        stack.push({ id: child, next: 0 });
      }
    }
  }
  const reached = new Set();
  const queue = [roots[0].id];
  while (queue.length) {
    const id = queue.pop();
    if (reached.has(id)) continue;
    reached.add(id);
    queue.push(...children.get(id));
  }
  const lost = nodes.find((node) => !reached.has(node.id));
  if (lost) return violation("unreachable", `Node ${lost.id} cannot be reached from the root.`);

  const normalized = { nodes };
  return { ok: true, plan: normalized, planHash: planHash(normalized), root: roots[0].id, children };
}

// sha256 of the normalized structure. Two plans that differ only in key order
// or in an omitted null have one hash.
export function planHash(plan) {
  const nodes = Array.isArray(plan?.nodes) ? plan.nodes : [];
  return hashRequest({
    schema: "diagnostic-plan/v1",
    nodes: nodes.map((node) => ({
      id: node?.id ?? null,
      after: node?.after ?? null,
      command: typeof node?.command === "string" ? node.command.trim() : null,
      tool: plain(node?.tool) ? { name: node.tool.name ?? null, arguments: node.tool.arguments ?? {} } : null,
      guard: plain(node?.guard) ? node.guard : null,
    })),
  });
}

// ---- phase 2: a plan written by the model -----------------------------------------------------------

const OPEN_TAG = `<${DIAGNOSTIC_PLAN_TAG}>`;
const CLOSE_TAG = `</${DIAGNOSTIC_PLAN_TAG}>`;

function countOf(text, needle) {
  let count = 0;
  for (let at = text.indexOf(needle); at !== -1; at = text.indexOf(needle, at + needle.length)) count += 1;
  return count;
}

// { found: false } when the text holds no block. Otherwise found is true and
// the rest is what validateDiagnosticPlan returns, or a contract violation for
// a second block, a block with no end, a block over the size bound, or text
// that is not JSON. Nothing is run here.
export function extractDiagnosticPlan(text, limits) {
  const body = typeof text === "string" ? text : "";
  const opens = countOf(body, OPEN_TAG);
  if (opens === 0) return { found: false };
  const bounds = resolveLimits(limits);
  const refuse = (code, reason) => ({ found: true, ...violation(code, reason) });
  if (opens > 1) return refuse("multiple-blocks", "The reply holds more than one diagnostic plan. One plan is read for one reply.");
  const start = body.indexOf(OPEN_TAG) + OPEN_TAG.length;
  const end = body.indexOf(CLOSE_TAG, start);
  if (end === -1 || countOf(body, CLOSE_TAG) !== 1) return refuse("unterminated-block", "The diagnostic plan block is not closed once.");
  let inner = body.slice(start, end);
  if (bytes(inner) > bounds.maxPlanTextBytes) return refuse("oversized-block", `The diagnostic plan is longer than ${bounds.maxPlanTextBytes} bytes.`);
  inner = inner.trim();
  const fenced = /^```(?:json)?[ \t]*\r?\n([\s\S]*?)\r?\n```$/.exec(inner);
  if (fenced) inner = fenced[1].trim();
  let parsed;
  try {
    parsed = JSON.parse(inner);
  } catch {
    return refuse("malformed-json", "The diagnostic plan is not JSON.");
  }
  return { found: true, ...validateDiagnosticPlan(parsed, bounds) };
}

// ---- phase 1: plans the harness writes --------------------------------------------------------------

const CONTEXT_VALUE = /^[A-Za-z0-9][A-Za-z0-9._:@/-]{0,252}$/;
const NAME_VALUE = /^[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?$/;

// The scope of an environment from config/clusters.json, checked value by
// value. Incident text never reaches here.
export function environmentScope(environment, brokerRunId) {
  if (!plain(environment)) return { ok: false, reason: "No environment was given." };
  const kubeContext = environment.kubeContext;
  const namespace = environment.namespace;
  const kafka = environment.kafka === undefined || environment.kafka === null ? "" : environment.kafka;
  if (typeof kubeContext !== "string" || !CONTEXT_VALUE.test(kubeContext) || literalProblem(kubeContext, "x")) {
    return { ok: false, reason: "The environment's kubeContext is not a plain context name." };
  }
  if (typeof namespace !== "string" || !NAME_VALUE.test(namespace) || namespace.length > 63) {
    return { ok: false, reason: "The environment's namespace is not a Kubernetes namespace name." };
  }
  if (typeof kafka !== "string" || (kafka !== "" && !NAME_VALUE.test(kafka))) {
    return { ok: false, reason: "The environment's kafka name is not a Kubernetes resource name." };
  }
  // The environment's own name and its Schema Registry URL, for the one
  // collector that is an HTTP read. Both are optional: a caller that gives the
  // kube context, namespace and Kafka name alone gets "" for each.
  const clusterName = typeof environment.name === "string" ? environment.name : "";
  const schemaRegistryUrl = typeof environment.schemaRegistryUrl === "string" ? environment.schemaRegistryUrl.trim() : "";
  if (schemaRegistryUrl !== "" && literalProblem(schemaRegistryUrl, "x")) {
    return { ok: false, reason: "The environment's schemaRegistryUrl is not a plain URL." };
  }
  return { ok: true, kubeContext, namespace, kafka, clusterName, schemaRegistryUrl, ...(environment.brokerMcp ? { brokerMcp: environment.brokerMcp, brokerRunId } : {}) };
}

function selector(scope) {
  return scope.kafka ? `strimzi.io/cluster=${scope.kafka}` : "strimzi.io/kind=Kafka";
}

// ---- collector parameters ---------------------------------------------------------------------------

export const SCHEMA_COMPATIBILITY_TOOL = "mcp__schema-registry__get_subject_compatibility";

const GROUP_ID = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;
const TOPIC_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,248}$/;
const SUBJECT_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,199}$/;
const MAX_BROKER_ID = 9999;

// Each parameter the operator can give a collector, and what its value has to be.
const PARAMETER_CHECKS = Object.freeze({
  group_id: (value) => typeof value === "string" && GROUP_ID.test(value),
  topic: (value) => typeof value === "string" && TOPIC_NAME.test(value) && value !== "." && value !== "..",
  broker_id: (value) => Number.isInteger(value) && value >= 0 && value <= MAX_BROKER_ID,
  subject: (value) => typeof value === "string" && SUBJECT_NAME.test(value),
});
export const COLLECTOR_PARAMETERS = Object.freeze(Object.keys(PARAMETER_CHECKS));

// The parameters of a diagnose run, checked value by value. They come from
// the command line, or from a diagnose file, and are literal: a template
// marker, a control character, an unknown key or a reserved key is refused.
// allowed narrows the keys to the ones one collector takes.
// Returns { ok: true, params } with a new object, or { ok: false, reason }.
export function validateCollectorParams(params, allowed = COLLECTOR_PARAMETERS) {
  if (params === undefined || params === null) return { ok: true, params: {} };
  if (!plain(params) || (Object.getPrototypeOf(params) !== Object.prototype && Object.getPrototypeOf(params) !== null)) {
    return { ok: false, reason: "The collector parameters are not a plain object." };
  }
  const known = Array.isArray(allowed) ? allowed : COLLECTOR_PARAMETERS;
  const out = {};
  for (const key of Object.keys(params)) {
    if (FORBIDDEN_SEGMENTS.has(key)) return { ok: false, reason: "The collector parameters use a reserved key." };
    if (!Object.hasOwn(PARAMETER_CHECKS, key) || !known.includes(key)) return { ok: false, reason: "The collector parameters hold a key that is not one of group_id, topic, broker_id and subject for this collector." };
    const value = params[key];
    if (typeof value === "string" && literalProblem(value, key)) return { ok: false, reason: `The parameter ${key} holds a template marker or a control character. Parameters are literal.` };
    if (!PARAMETER_CHECKS[key](value)) return { ok: false, reason: `The parameter ${key} is not a valid value.` };
    out[key] = value;
  }
  return { ok: true, params: out };
}

function podIndex(params) {
  return params?.broker_id !== undefined ? `,apps.kubernetes.io/pod-index=${params.broker_id}` : "";
}

// The nine read-only collectors of the pinned ontology (operational/collectors.yaml,
// 0.4.0). Eight are one namespaced `kubectl get` each, scoped by the
// environment's Kafka name, and one is a GET on the environment's Schema
// Registry. None runs kubectl exec, and none reads a Secret: the certificate
// read is of cert-manager Certificate resources, never of the Secret that holds
// the key. covers says what the read shows. params are the parameters a
// collector takes and requiredParams the ones it cannot run without: a missing
// one is never made up, and the collector is skipped. The six collectors added
// after broker health, storage and ownership also need the environment's Kafka
// name: without it their read would take in every Kafka of the namespace, so
// they build nothing. A read that answers is
// not yet an observation: verifyCollectorReceipt says whether what came back
// holds the telemetry the collector stands for. A collector that is not here
// is returned as unmapped, with its abstention line.
export const ONTOLOGY_COLLECTOR_COMMANDS = Object.freeze({
  "ksre:collector/inspect-broker-health": Object.freeze({
    covers: "Broker pod phase, readiness and restart counts.",
    params: Object.freeze(["broker_id"]),
    requiredParams: Object.freeze([]),
    command: (scope, params = {}) => `kubectl --context ${scope.kubeContext} -n ${scope.namespace} get pods -l ${selector(scope)}${podIndex(params)} -o wide`,
  }),
  "ksre:collector/inspect-storage-status": Object.freeze({
    covers: "Broker volume claims: status and capacity. The StorageClass expansion flag and disk use are not read.",
    params: Object.freeze([]),
    requiredParams: Object.freeze([]),
    command: (scope) => `kubectl --context ${scope.kubeContext} -n ${scope.namespace} get pvc -l ${selector(scope)}`,
  }),
  "ksre:collector/inspect-resource-ownership": Object.freeze({
    covers: "Strimzi Kafka resource metadata, ownerReferences and reconciling controller annotations (no Secret payloads).",
    params: Object.freeze([]),
    requiredParams: Object.freeze([]),
    command: (scope) => scope.kafka
      ? `kubectl --context ${scope.kubeContext} -n ${scope.namespace} get kafka ${scope.kafka} -o json`
      : `kubectl --context ${scope.kubeContext} -n ${scope.namespace} get kafka -o json`,
  }),
  "ksre:collector/inspect-isr-status": Object.freeze({
    covers: "KafkaTopic resources of the cluster: replication, in-sync replica and under-replicated partition status, when the resource carries it.",
    params: Object.freeze(["topic"]),
    requiredParams: Object.freeze([]),
    command: (scope, params = {}) => (scope?.kafka
      ? `kubectl --context ${scope.kubeContext} -n ${scope.namespace} get kafkatopics -l ${selector(scope)}${params?.topic ? ` --field-selector metadata.name=${params.topic}` : ""} -o json`
      : null),
  }),
  "ksre:collector/inspect-tls-cert-metadata": Object.freeze({
    covers: "cert-manager Certificate metadata: expiry, issuer, names and renewal. No Secret and no key material is read.",
    params: Object.freeze([]),
    requiredParams: Object.freeze([]),
    allows_secrets: false,
    command: (scope) => (scope?.kafka
      ? `kubectl --context ${scope.kubeContext} -n ${scope.namespace} get certificates -l ${selector(scope)} -o json`
      : null),
  }),
  "ksre:collector/inspect-argocd-sync-drift": Object.freeze({
    covers: "Argo CD Application sync status, synced revision and source binding. No repository credential is read.",
    params: Object.freeze([]),
    requiredParams: Object.freeze([]),
    command: (scope) => (scope?.kafka
      ? `kubectl --context ${scope.kubeContext} -n ${scope.namespace} get applications.argoproj.io -l ${selector(scope)} -o json`
      : null),
  }),
  "ksre:collector/inspect-cfs-cpu-throttling": Object.freeze({
    covers: "Broker pods with their CFS throttled-period counters, when the pod carries them. CPU use alone is not throttling.",
    params: Object.freeze(["broker_id"]),
    requiredParams: Object.freeze([]),
    command: (scope, params = {}) => (scope?.kafka
      ? `kubectl --context ${scope.kubeContext} -n ${scope.namespace} get pods -l ${selector(scope)},strimzi.io/broker-role=true${podIndex(params)} -o json`
      : null),
  }),
  "ksre:collector/inspect-consumer-group-state": Object.freeze({
    covers: "One consumer group's state and lag, from the cluster's KafkaConsumerGroup resource. No offset is reset and no Kafka client is run.",
    params: Object.freeze(["group_id"]),
    requiredParams: Object.freeze(["group_id"]),
    command: (scope, params = {}) => (scope?.kafka && params?.group_id
      ? `kubectl --context ${scope.kubeContext} -n ${scope.namespace} get kafkaconsumergroups -l ${selector(scope)} --field-selector metadata.name=${params.group_id} -o json`
      : null),
  }),
  "ksre:collector/inspect-schema-compatibility": Object.freeze({
    kind: "tool",
    covers: "One subject's compatibility level and registered version numbers, from the environment's Schema Registry. No schema body and no message is read.",
    params: Object.freeze(["subject"]),
    requiredParams: Object.freeze(["subject"]),
    tool: (scope, params = {}) => (scope?.kafka && params?.subject
      ? {
        name: SCHEMA_COMPATIBILITY_TOOL,
        arguments: {
          ...(scope.clusterName ? { cluster: scope.clusterName } : {}),
          namespace: scope.namespace,
          kafka: scope.kafka,
          subject: params.subject,
        },
      }
      : null),
  }),
});

const SCHEMA_COLLECTOR = "ksre:collector/inspect-schema-compatibility";

// The parameters one collector uses, out of the ones the run was given.
export function collectorParams(collector, params) {
  const entry = Object.hasOwn(ONTOLOGY_COLLECTOR_COMMANDS, collector) ? ONTOLOGY_COLLECTOR_COMMANDS[collector] : null;
  const out = {};
  if (!entry || !plain(params)) return out;
  for (const key of entry.params) {
    if (Object.hasOwn(params, key) && params[key] !== undefined) out[key] = params[key];
  }
  return out;
}

// What a mapped collector runs for this scope and these parameters:
// { kind: "command", command, literal }, { kind: "tool", tool, literal }, or
// null when a required parameter is missing. literal is the text a receipt of
// that node carries, before scrubbing.
export function collectorAction(collector, scope, params = {}) {
  const entry = Object.hasOwn(ONTOLOGY_COLLECTOR_COMMANDS, collector) ? ONTOLOGY_COLLECTOR_COMMANDS[collector] : null;
  if (!entry || !plain(scope)) return null;
  if (entry.requiredParams.some((key) => params?.[key] === undefined)) return null;
  if (entry.kind === "tool") {
    const tool = entry.tool(scope, params);
    return tool ? { kind: "tool", tool, literal: `${tool.name} ${canonicalJson(tool.arguments)}` } : null;
  }
  const command = entry.command(scope, params);
  return typeof command === "string" ? { kind: "command", command, literal: command } : null;
}

const PLACEHOLDER = /(?<![A-Za-z0-9_.-])[A-Z][A-Z0-9_]+(?![A-Za-z0-9_])/;
const ANGLE = /<[^>\n]*>/;
const CLI_COMMAND = /^node src\/cli\.mjs(?:\s|$)/;

// The command with the scope words replaced. `values` gives each word's text:
// the environment's own value to fill it, or "" to take the word out.
function replaceScope(command, scope, values) {
  if (!scope) return command;
  const word = (name) => new RegExp(`(?<![A-Za-z0-9_.-])${name}(?![A-Za-z0-9_])`, "g");
  let text = command.replace(word("CONTEXT"), values.kubeContext).replace(word("NAMESPACE"), values.namespace);
  if (scope.kafka) text = text.replace(word("KAFKA"), values.kafka);
  return text;
}

function fillScope(command, scope) {
  return replaceScope(command, scope, scope);
}

// True when the command, as the runbook wrote it, still holds a word to fill
// in after the scope words are taken out. The written text is what is tested,
// so an environment whose own name is in capitals is not taken for a placeholder.
function holdsPlaceholder(written, scope) {
  const rest = replaceScope(written, scope, { kubeContext: "", namespace: "", kafka: "" });
  return PLACEHOLDER.test(rest) || ANGLE.test(rest);
}

// A chain of a runbook's Check commands, each run only when the one before it
// exited 0. options: { includeCli, environment, limits }. CONTEXT, NAMESPACE
// and KAFKA are filled from options.environment, and from nothing else. The
// chain stops before the first command that still holds an UPPERCASE word or
// an <angle> word, and that command and every one after it are in skipped.
// Returns { ok, plan, planHash, source: "runbook", included, skipped, stoppedAt, reason }.
export function buildRunbookDiagnosticPlan(runbook, options = {}) {
  const none = (reason, skipped = []) => ({ ok: false, plan: null, planHash: null, source: "runbook", included: [], skipped, stoppedAt: null, reason });
  if (!plain(runbook) || !Array.isArray(runbook.check)) return none("The runbook has no Check commands.");
  if (Array.isArray(runbook.problems) && runbook.problems.length > 0) return none("The runbook does not hold to the runbook format, so its commands are not planned.");
  const limits = resolveLimits(options.limits);
  let scope = null;
  if (options.environment !== undefined && options.environment !== null) {
    const checked = environmentScope(options.environment);
    if (!checked.ok) return none(checked.reason);
    scope = checked;
  }
  const nodes = [];
  const included = [];
  const skipped = [];
  let stoppedAt = null;
  for (const raw of runbook.check) {
    const written = typeof raw === "string" ? raw.trim() : "";
    if (written === "") continue;
    if (stoppedAt !== null) {
      skipped.push({ command: written, reason: "after-stop" });
      continue;
    }
    if (CLI_COMMAND.test(written) && options.includeCli !== true) {
      skipped.push({ command: written, reason: "cli" });
      continue;
    }
    const command = fillScope(written, scope);
    if (holdsPlaceholder(written, scope)) {
      stoppedAt = written;
      skipped.push({ command: written, reason: "placeholder" });
      continue;
    }
    if (nodes.length >= limits.maxNodes) {
      stoppedAt = written;
      skipped.push({ command: written, reason: "node-cap" });
      continue;
    }
    const id = `check-${nodes.length + 1}`;
    nodes.push(nodes.length === 0
      ? { id, after: null, command }
      : { id, after: nodes[nodes.length - 1].id, command, guard: { return_code: 0 } });
    included.push(command);
  }
  if (nodes.length === 0) return { ...none("No Check command of the runbook can run as written.", skipped), stoppedAt };
  const checked = validateDiagnosticPlan({ nodes }, limits);
  if (!checked.ok) return { ...none(checked.reason, skipped), stoppedAt, code: checked.code, failureClass: checked.failureClass };
  return { ok: true, plan: checked.plan, planHash: checked.planHash, source: "runbook", included, skipped, stoppedAt, reason: "" };
}

// The plan of the first valid runbook whose pattern matches the finding line.
export function planFromFindingRunbooks(runbooks, findingLine, options = {}) {
  const usable = (Array.isArray(runbooks) ? runbooks : []).filter((runbook) => plain(runbook) && Array.isArray(runbook.problems) && runbook.problems.length === 0);
  const matched = matchRunbooks(usable, findingLine);
  if (matched.length === 0) {
    return { ok: false, plan: null, planHash: null, source: "runbook", included: [], skipped: [], stoppedAt: null, reason: "No runbook matches the finding.", runbook: null, matched: 0 };
  }
  const chosen = matched[0];
  return { ...buildRunbookDiagnosticPlan(chosen, options), runbook: chosen.name ?? chosen.title ?? null, matched: matched.length };
}

function contactOf(reply) {
  const result = reply?.envelope?.result;
  const violations = Array.isArray(result?.violations) ? result.violations : [];
  return {
    tool: "plan_diagnostics",
    sent: reply?.sent === true,
    verdict: result?.verdict ?? null,
    claimStatus: result?.claim_status ?? null,
    codes: violations.map((item) => item?.code).filter((item) => typeof item === "string"),
    rules: violations.map((item) => item?.rule).filter((item) => typeof item === "string"),
    failureMode: result?.failure_mode ?? null,
    service: reply?.service ?? null,
  };
}

const PARAMETER_FLAGS = Object.freeze({ group_id: "--group", topic: "--topic", broker_id: "--broker-id", subject: "--subject" });

function skippedReason(skipped) {
  const parts = skipped.map((item) => {
    if (item.reason === "unconfigured-registry") return `${item.collector} needs the environment's schemaRegistryUrl, which is not set`;
    if (item.reason === "unconfigured-kafka") return `${item.collector} needs the environment's kafka name, which is not set, so its read cannot be told apart from another Kafka in the namespace`;
    return `${item.collector} needs ${PARAMETER_FLAGS[item.parameter] ?? item.parameter}, which was not given`;
  });
  return `No collector of the plan could run: ${parts.join("; ")}. Nothing was made up in its place.`;
}

// Asks the verifier for the read-only collectors of a symptom and turns the
// ones in ONTOLOGY_COLLECTOR_COMMANDS into a chain of reads, scoped by the
// environment and by the parameters the operator gave, and by nothing else.
// A collector that needs a parameter nobody gave, or a registry the
// environment does not name, is in skipped with its abstention line: no node
// is built for it and no value is made up. Returns
// { plan, planHash, source: "ontology", mappedCollectors, unmappedCollectors, abstentions, skipped, contact, reason }.
// plan is null when nothing could be mapped. Never throws.
export async function buildOntologyDiagnosticPlan({ symptom, environment, parameters = {}, verifierOptions = {}, limits } = {}) {
  const empty = (reason, contact = contactOf(null)) => ({
    plan: null, planHash: null, source: "ontology", mappedCollectors: [], unmappedCollectors: [], abstentions: [], skipped: [], contact, reason,
  });
  if (typeof symptom !== "string" || !SYMPTOM.test(symptom)) return empty("The symptom is not a ksre:symptom id.");
  const scope = environmentScope(environment);
  if (!scope.ok) return empty(scope.reason);
  // A parameter that is not a literal of the right shape stops here, before the verifier is asked.
  const given = validateCollectorParams(parameters);
  if (!given.ok) return empty(given.reason);
  let reply = null;
  try {
    reply = await callVerifier("plan_diagnostics", { symptom }, verifierOptions);
  } catch {
    reply = null;
  }
  const contact = contactOf(reply);
  const { checks } = planChecks(reply?.envelope);
  if (checks.length === 0) return empty("The verifier named no read-only collector for the symptom.", contact);
  const bounds = resolveLimits(limits);
  const nodes = [];
  const mappedCollectors = [];
  const unmappedCollectors = [];
  const skipped = [];
  const abstentions = [];
  const abstain = (check) => abstentions.push(abstentionLine({ check, condition: null, from: "plan_diagnostics" }));
  for (const collector of checks) {
    const entry = Object.hasOwn(ONTOLOGY_COLLECTOR_COMMANDS, collector) ? ONTOLOGY_COLLECTOR_COMMANDS[collector] : null;
    if (!entry || nodes.length >= bounds.maxNodes) {
      unmappedCollectors.push(collector);
      abstain(collector);
      continue;
    }
    const missing = entry.requiredParams.find((key) => given.params[key] === undefined);
    if (missing !== undefined) {
      skipped.push({ collector, reason: "missing-parameter", parameter: missing });
      abstain(collector);
      continue;
    }
    if (collector === SCHEMA_COLLECTOR && !scope.schemaRegistryUrl) {
      skipped.push({ collector, reason: "unconfigured-registry", parameter: "schemaRegistryUrl" });
      abstain(collector);
      continue;
    }
    // Without the Kafka name, a read of one of the six newer collectors would
    // cover every Kafka in the namespace, and nothing in it could be bound to one.
    if (!LEGACY_COLLECTORS.has(collector) && !scope.kafka) {
      skipped.push({ collector, reason: "unconfigured-kafka", parameter: "kafka" });
      abstain(collector);
      continue;
    }
    const usedParams = collectorParams(collector, given.params);
    const action = collectorAction(collector, scope, usedParams);
    if (!action) {
      unmappedCollectors.push(collector);
      abstain(collector);
      continue;
    }
    const id = collector.slice(collector.lastIndexOf("/") + 1);
    const what = action.kind === "tool" ? { tool: action.tool } : { command: action.command };
    nodes.push(nodes.length === 0
      ? { id, after: null, ...what }
      : { id, after: nodes[nodes.length - 1].id, ...what, guard: { return_code: 0 } });
    mappedCollectors.push({ collector, nodeId: id, covers: entry.covers, ...(Object.keys(usedParams).length > 0 ? { params: usedParams } : {}) });
  }
  if (nodes.length === 0) {
    const reason = skipped.length > 0 ? skippedReason(skipped) : "No collector of the plan has a kubectl read in the harness.";
    return { ...empty(reason, contact), unmappedCollectors, abstentions, skipped };
  }
  const checked = validateDiagnosticPlan({ nodes }, bounds);
  if (!checked.ok) return { ...empty(checked.reason, contact), unmappedCollectors: checks, abstentions: checks.map((check) => abstentionLine({ check, condition: null, from: "plan_diagnostics" })), skipped };
  return { plan: checked.plan, planHash: checked.planHash, source: "ontology", mappedCollectors, unmappedCollectors, abstentions, skipped, contact, reason: "" };
}

// ---- what a collector's receipt has to hold ---------------------------------------------------------

const LEGACY_COLLECTORS = new Set([
  "ksre:collector/inspect-broker-health",
  "ksre:collector/inspect-storage-status",
  "ksre:collector/inspect-resource-ownership",
]);
const COMPATIBILITY_LEVELS = new Set(["BACKWARD", "BACKWARD_TRANSITIVE", "FORWARD", "FORWARD_TRANSITIVE", "FULL", "FULL_TRANSITIVE", "NONE"]);
const GROUP_STATES = new Set(["Empty", "Stable", "CompletingRebalance", "PreparingRebalance", "Dead"]);
const CFS_KEYS = Object.freeze(["cfsThrottledPeriods", "cfs_throttled_periods", "throttledPeriods", "container_cpu_cfs_throttled_periods_total"]);
const CFS_ANNOTATION = "ksre.io/cfs-throttled-periods";
const CERT_EXPIRY_KEYS = Object.freeze(["notAfter", "certExpiration"]);
const CERT_IDENTITY_KEYS = Object.freeze(["issuerRef", "issuer", "issuerDn", "subject", "dnsNames", "renewalTime", "strimzi.io/cluster-ca-cert-generation"]);
const CERT_KINDS = new Set(["Certificate", "Kafka", "Pod"]);
const CREDENTIAL_KEYS = new Set(["password", "passwd", "token", "bearertoken", "sshprivatekey", "privatekey", "tlsclientcertkey", "githubappprivatekey"]);
const PRIVATE_KEY = /-----BEGIN [A-Z0-9 ]{0,40}PRIVATE KEY-----/;
const SECRET_KIND_TEXT = /"kind"\s*:\s*"Secret(?:List)?"/;
const REDACTED = "[redacted]";
const CLUSTER_LABEL = "strimzi.io/cluster";
const POD_INDEX_LABEL = "apps.kubernetes.io/pod-index";

function parsedObject(text) {
  try {
    const value = JSON.parse(text);
    return plain(value) ? value : null;
  } catch {
    return null;
  }
}

// The records of a payload: the items of a list, or the payload itself.
function recordsOf(payload) {
  if (Array.isArray(payload.items)) return payload.items.filter(plain);
  return [payload];
}

function isSecret(value) {
  return value.kind === "Secret" || value.kind === "SecretList" || Object.hasOwn(value, "stringData") || plain(value.data);
}

function text(value) {
  return typeof value === "string" && value !== "" ? value : undefined;
}

function recordName(record) {
  return text(record.metadata?.name);
}

function recordNamespace(record) {
  return text(record.metadata?.namespace) ?? text(record.namespace);
}

// The Kafka cluster a record says it belongs to, when it says so in text.
function recordKafka(record) {
  return text(record.metadata?.labels?.[CLUSTER_LABEL]) ?? text(record.kafka) ?? (record.kind === "Kafka" ? recordName(record) : undefined);
}

// False when the record names, in so many words, another namespace, another
// Kafka cluster or another environment than the scope's. A record that names
// none of them does not differ.
function sameTarget(record, scope) {
  for (const namespace of [text(record.metadata?.namespace), text(record.namespace), text(record.spec?.destination?.namespace)]) {
    if (namespace !== undefined && namespace !== scope.namespace) return false;
  }
  if (scope.kafka) {
    for (const kafka of [text(record.metadata?.labels?.[CLUSTER_LABEL]), text(record.metadata?.annotations?.[CLUSTER_LABEL]), text(record.kafka), record.kind === "Kafka" ? recordName(record) : undefined]) {
      if (kafka !== undefined && kafka !== scope.kafka) return false;
    }
  }
  const cluster = text(record.cluster);
  if (scope.clusterName && cluster !== undefined && cluster !== scope.clusterName) return false;
  return true;
}

// True when the record says it is in the scope's namespace and says, in a
// cluster label, a kafka field or a cluster annotation, that it belongs to the
// scope's Kafka. A scope with no Kafka name binds nothing. The record's own
// name counts only for a Kafka resource: a Certificate or an Application that
// happens to be called what the Kafka is called says nothing about whose it is.
function boundTo(record, scope) {
  if (typeof scope.kafka !== "string" || scope.kafka === "") return false;
  if (recordNamespace(record) !== scope.namespace) return false;
  const destination = text(record.spec?.destination?.namespace);
  if (record.kind === "Application" && destination !== undefined && destination !== scope.namespace) return false;
  if (recordKafka(record) === scope.kafka) return true;
  const annotations = plain(record.metadata?.annotations) ? record.metadata.annotations : {};
  return record.metadata?.labels?.[CLUSTER_LABEL] === undefined && annotations[CLUSTER_LABEL] === scope.kafka;
}

function count(value) {
  return typeof value === "number" && Number.isFinite(value) && value >= 0;
}

function countText(value) {
  return count(value) || (typeof value === "string" && /^(?:0|[1-9][0-9]{0,15})$/.test(value));
}

function wholeList(value) {
  return Array.isArray(value) && value.every((item) => Number.isInteger(item) && item >= 0);
}

// A pod is broker n when its pod-index label says n, or its name ends in -n.
function isBroker(record, brokerId) {
  const index = record.metadata?.labels?.[POD_INDEX_LABEL];
  if (index !== undefined) return String(index) === String(brokerId);
  for (const value of [record.brokerId, record.broker_id]) {
    if (value !== undefined) return String(value) === String(brokerId);
  }
  const name = recordName(record) ?? text(record.pod) ?? "";
  return new RegExp(`-${brokerId}$`).test(name);
}

function hasIsrStatus(record, topic) {
  const status = plain(record.status) ? record.status : {};
  const name = recordName(record) ?? text(record.topic) ?? text(status.topicName);
  if (name === undefined || (topic !== undefined && name !== topic && status.topicName !== topic)) return false;
  for (const holder of [record, status]) {
    if (count(holder.underReplicatedPartitions) || count(holder.isrShrinkRate)) return true;
    if (count(holder.inSyncReplicas) || (Array.isArray(holder.inSyncReplicas) && holder.inSyncReplicas.length > 0 && wholeList(holder.inSyncReplicas))) return true;
    const partitions = holder.partitions;
    if (Array.isArray(partitions) && partitions.length > 0 && partitions.every((item) => plain(item) && wholeList(item.isr) && wholeList(item.replicas) && item.replicas.length > 0)) return true;
  }
  // A Ready condition, a replica count and a partition count say the topic
  // exists and how it was asked for. None of them is in-sync replica telemetry.
  return false;
}

function hasGroupState(record, groupId) {
  if (groupId === undefined) return false;
  const status = plain(record.status) ? record.status : {};
  const name = recordName(record) ?? text(record.groupId) ?? text(record.group_id) ?? text(record.group);
  if (name !== groupId) return false;
  const state = text(record.state) ?? text(status.state);
  if (state === undefined || !GROUP_STATES.has(state)) return false;
  for (const holder of [record, status]) {
    if (count(holder.totalLag) || count(holder.lag)) return true;
    const partitions = holder.partitions;
    if (Array.isArray(partitions) && partitions.length > 0 && partitions.every((item) => plain(item) && count(item.lag))) return true;
  }
  return false;
}

function holdsCredential(value, depth = 0) {
  if (depth > MAX_DEPTH) return true;
  if (typeof value === "string") return /^[a-z][a-z0-9+.-]*:\/\/[^/\s@]+@/i.test(value);
  if (Array.isArray(value)) return value.some((item) => holdsCredential(item, depth + 1));
  if (!plain(value)) return false;
  return Object.entries(value).some(([key, item]) => CREDENTIAL_KEYS.has(key.toLowerCase()) || holdsCredential(item, depth + 1));
}

function hasSyncStatus(record) {
  if (record.kind !== "Application") return false;
  const sync = record.status?.sync;
  if (!plain(sync) || text(sync.status) === undefined || text(sync.revision) === undefined) return false;
  const spec = plain(record.spec) ? record.spec : {};
  const sources = plain(spec.source) ? [spec.source] : (Array.isArray(spec.sources) ? spec.sources : []);
  if (sources.length === 0 || !sources.every((item) => plain(item) && text(item.repoURL) !== undefined)) return false;
  return !holdsCredential(spec);
}

function hasCertMetadata(record) {
  if (!CERT_KINDS.has(record.kind)) return false;
  const holders = [record, record.status, record.spec, record.metadata?.annotations];
  for (const list of [record.certificates, record.status?.certificates]) {
    if (Array.isArray(list)) holders.push(...list);
  }
  const found = holders.filter(plain);
  const expires = found.some((holder) => CERT_EXPIRY_KEYS.some((key) => typeof holder[key] === "string" && Number.isFinite(Date.parse(holder[key]))));
  const named = found.some((holder) => CERT_IDENTITY_KEYS.some((key) => {
    const value = holder[key];
    if (typeof value === "string") return value !== "";
    if (Array.isArray(value)) return value.length > 0;
    return plain(value) && Object.keys(value).length > 0;
  }));
  return expires && named;
}

// CFS throttling is a counter of throttled periods. CPU use, a CPU limit and
// a restart count are not that counter, whatever they suggest.
function hasCfsThrottling(record, brokerId) {
  if (brokerId !== undefined && !isBroker(record, brokerId)) return false;
  const holders = [record, record.status, record.metrics];
  for (const list of [record.containers, record.status?.containerStatuses]) {
    if (Array.isArray(list)) holders.push(...list);
  }
  if (holders.filter(plain).some((holder) => CFS_KEYS.some((key) => count(holder[key])))) return true;
  return countText(record.metadata?.annotations?.[CFS_ANNOTATION]);
}

function hasSubjectCompatibility(payload, scope, subject) {
  if (subject === undefined || payload.kind !== "SchemaSubjectCompatibility" || payload.subject !== subject) return false;
  if (payload.namespace !== scope.namespace) return false;
  if (!scope.kafka || payload.kafka !== scope.kafka) return false;
  if (scope.clusterName && payload.cluster !== scope.clusterName) return false;
  if (typeof payload.compatibilityLevel !== "string" || !COMPATIBILITY_LEVELS.has(payload.compatibilityLevel)) return false;
  const versions = payload.versions;
  if (!Array.isArray(versions) || versions.length === 0 || !versions.every((item) => Number.isInteger(item) && item >= 1)) return false;
  if (payload.versionCount !== versions.length) return false;
  for (const key of ["compatible", "is_compatible"]) {
    if (Object.hasOwn(payload, key) && typeof payload[key] !== "boolean") return false;
  }
  return true;
}

// The first column of each line of `kubectl get pods -o wide`, without the header.
function podNames(stdout) {
  return stdout.split("\n").map((line) => line.trim().split(/\s+/)[0]).filter((name) => name && name !== "NAME");
}

// True when the receipt of a collector's node observes what the collector
// stands for, for this scope and these parameters. A read that exited 0 is not
// enough. The receipt must not be a Secret or hold a private key, and it must
// not name another namespace, Kafka cluster or environment than the scope's.
// The three collectors the harness has always read (broker health, storage,
// ownership) stay as they were: their text or JSON counts unless one of those
// refusals holds. Each of the other six has to hold, in JSON, at least one
// record bound to the scope's namespace and Kafka name with that collector's
// own telemetry: an in-sync replica, under-replication or ISR-change value
// (a Ready condition or a replica count is not one), a group state with its lag, a sync status with its revision and
// source, a certificate expiry with its issuer, a CFS throttled-period
// counter, or a compatibility level with at least one registered version. So
// CPU use alone is not CFS throttling, and a compatibility mode with no
// registered schema is not schema evidence. scope is what environmentScope
// returns; with none, only the three older collectors can count. The receipt
// is the scrubbed one, so for these six a redaction mark in it, on stdout or
// on stderr, also means no credit: a Certificate whose spec sets privateKey
// options is one such read. A private key marker on either stream means no
// credit for any collector.
// Never throws.
export function verifyCollectorReceipt(collector, receipt, scope, params = {}) {
  try {
    if (typeof collector !== "string" || !Object.hasOwn(ONTOLOGY_COLLECTOR_COMMANDS, collector)) return false;
    if (!plain(receipt) || receipt.return_code !== 0 || receipt.failureClass) return false;
    const stdout = typeof receipt.stdout === "string" ? receipt.stdout : "";
    const stderr = typeof receipt.stderr === "string" ? receipt.stderr : "";
    if (PRIVATE_KEY.test(stdout) || PRIVATE_KEY.test(stderr)) return false;
    const checked = validateCollectorParams(params, ONTOLOGY_COLLECTOR_COMMANDS[collector].params);
    if (!checked.ok) return false;
    const given = checked.params;
    const bound = plain(scope) && scope.ok !== false && typeof scope.namespace === "string" && scope.namespace !== "" ? scope : null;
    const payload = parsedObject(stdout);
    const records = payload ? recordsOf(payload) : [];
    if (payload && (isSecret(payload) || records.some(isSecret))) return false;
    if (payload?.source === BROKER_SOURCE) return holdsBrokerReceipt(payload, collector, bound, given, receipt);
    if (payload && bound && ![payload, ...records].every((record) => sameTarget(record, bound))) return false;

    if (LEGACY_COLLECTORS.has(collector)) {
      if (SECRET_KIND_TEXT.test(stdout)) return false;
      if (collector === "ksre:collector/inspect-broker-health" && given.broker_id !== undefined) {
        return payload
          ? records.some((record) => isBroker(record, given.broker_id))
          : podNames(stdout).some((name) => new RegExp(`-${given.broker_id}$`).test(name));
      }
      return true;
    }

    // A receipt is scrubbed before it is kept, so key material a read returned
    // is a redaction mark by now, on stdout or on stderr. A read with one is
    // not counted as telemetry. Neither is a read for a scope with no Kafka
    // name: nothing in it can be bound to one Kafka of the namespace.
    if (!payload || !bound || typeof bound.kafka !== "string" || bound.kafka === "") return false;
    if (stdout.includes(REDACTED) || stderr.includes(REDACTED)) return false;
    if (collector === SCHEMA_COLLECTOR) return hasSubjectCompatibility(payload, bound, given.subject);
    const mine = records.filter((record) => boundTo(record, bound));
    switch (collector) {
      case "ksre:collector/inspect-isr-status":
        return mine.some((record) => hasIsrStatus(record, given.topic));
      case "ksre:collector/inspect-consumer-group-state":
        return mine.some((record) => hasGroupState(record, given.group_id));
      case "ksre:collector/inspect-argocd-sync-drift":
        return mine.some(hasSyncStatus);
      case "ksre:collector/inspect-tls-cert-metadata":
        return mine.some(hasCertMetadata);
      case "ksre:collector/inspect-cfs-cpu-throttling":
        return mine.some((record) => hasCfsThrottling(record, given.broker_id));
      default:
        return false;
    }
  } catch {
    return false;
  }
}

// ---- receipts ---------------------------------------------------------------------------------------

// The longest prefix of text that fits in max bytes, never cutting a character.
function clip(text, max) {
  if (max <= 0) return { text: "", cut: text !== "" };
  if (bytes(text) <= max) return { text, cut: false };
  let out = "";
  let used = 0;
  for (const point of text) {
    const size = Buffer.byteLength(point, "utf8");
    if (used + size > max) break;
    out += point;
    used += size;
  }
  return { text: out, cut: true };
}

// Scrubbed first, cut second: a cut through a credential would leave a piece
// the scrubber no longer knows. stderr gets at most a quarter of the room.
function publicReceipt(raw, maxBytes) {
  const code = Number.isInteger(raw?.return_code) ? raw.return_code : (Number.isInteger(raw?.code) ? raw.code : -1);
  const stderr = clip(scrubText(String(raw?.stderr ?? "")), Math.floor(maxBytes / 4));
  const stdout = clip(scrubText(String(raw?.stdout ?? "")), maxBytes - bytes(stderr.text));
  return {
    receipt: { return_code: code, stdout: stdout.text, stderr: stderr.text },
    truncated: stdout.cut || stderr.cut || raw?.truncated === true,
  };
}

export function receiptHash(receipt) {
  return hashRequest({
    return_code: Number.isInteger(receipt?.return_code) ? receipt.return_code : null,
    stdout: String(receipt?.stdout ?? ""),
    stderr: String(receipt?.stderr ?? ""),
  });
}

function receiptBytes(receipt) {
  return bytes(receipt.stdout) + bytes(receipt.stderr);
}

function scrubDeep(value, depth = 0) {
  if (depth > MAX_DEPTH) return "[redacted]";
  if (typeof value === "string") return scrubText(value);
  if (Array.isArray(value)) return value.map((item) => scrubDeep(item, depth + 1));
  if (plain(value)) {
    const out = {};
    for (const [key, item] of Object.entries(value)) out[scrubText(key)] = scrubDeep(item, depth + 1);
    return out;
  }
  return value ?? null;
}

// ---- running one node -------------------------------------------------------------------------------

function sandboxRoot(env) {
  const raw = env?.KAFKA_SRE_SANDBOX_WORKDIR;
  if (typeof raw !== "string" || raw.trim() === "") return "";
  return path.resolve(raw);
}

function inside(parent, child) {
  const rel = path.relative(path.resolve(parent), path.resolve(child));
  return rel === "" || (!rel.startsWith("..") && !path.isAbsolute(rel));
}

// Where both audit files of a plan go: --audit, else KAFKA_SRE_AUDIT, else
// <outbox>/audit, else <root>/outbox/audit, where root is the harness folder
// unless the caller names another. With a sandbox workdir set, the
// outbox defaults to the one inside it, and a folder that resolves outside the
// workdir is replaced by <workdir>/outbox/audit, so a rehearsal cannot write
// into the real outbox.
export function substitutionAuditDir(runtime = {}) {
  const env = runtime.env ?? process.env;
  const sandbox = sandboxRoot(env);
  const outbox = typeof runtime.outboxDir === "string" && runtime.outboxDir !== ""
    ? runtime.outboxDir
    : (sandbox ? path.join(sandbox, "outbox") : undefined);
  const root = typeof runtime.root === "string" && runtime.root !== "" ? runtime.root : HARNESS_ROOT;
  const dir = resolveAuditDir({ flag: runtime.auditDir, env, outbox, root });
  if (!sandbox) return dir;
  if (dir && inside(sandbox, dir)) return dir;
  return path.join(sandbox, "outbox", "audit");
}

// The child's environment and folder. In a sandbox the three sandbox variables
// go to the child as they are, and it starts in the sandbox workdir.
function childSettings(env) {
  const sandbox = env?.KAFKA_SRE_SANDBOX === "1" ? sandboxRoot(env) : "";
  const out = { ...env };
  if (env?.KAFKA_SRE_SANDBOX === "1") {
    out.KAFKA_SRE_SANDBOX = "1";
    for (const key of ["KAFKA_SRE_SANDBOX_CONFIG", "KAFKA_SRE_SANDBOX_WORKDIR"]) {
      if (typeof env[key] === "string" && env[key] !== "") out[key] = env[key];
    }
  }
  return { env: out, cwd: sandbox || undefined };
}

// Runs a fixed argv with no shell. Never rejects: a failure to start, a
// timeout and an output over the buffer are a receipt with a non-zero code.
export function runArgv(argv, options = {}) {
  return new Promise((resolve) => {
    if (!Array.isArray(argv) || argv.length === 0 || !argv.every((word) => typeof word === "string")) {
      resolve({ return_code: -1, stdout: "", stderr: "The command has no words.", errorCode: "EINVAL" });
      return;
    }
    try {
      execFile(argv[0], argv.slice(1), {
        shell: false,
        windowsHide: true,
        encoding: "utf8",
        timeout: options.timeoutMs,
        maxBuffer: MAX_CHILD_BUFFER,
        env: options.env,
        cwd: options.cwd,
      }, (error, stdout, stderr) => {
        if (!error) {
          resolve({ return_code: 0, stdout: String(stdout ?? ""), stderr: String(stderr ?? "") });
          return;
        }
        const overflow = error.code === "ERR_CHILD_PROCESS_STDIO_MAXBUFFER";
        resolve({
          return_code: Number.isInteger(error.code) ? error.code : -1,
          stdout: String(stdout ?? ""),
          stderr: String(stderr ?? "") || String(error.message ?? ""),
          timedOut: error.killed === true && !overflow,
          truncated: overflow,
          errorCode: typeof error.code === "string" ? error.code : "",
        });
      });
    } catch (error) {
      resolve({ return_code: -1, stdout: "", stderr: String(error?.message ?? "The command could not start."), errorCode: typeof error?.code === "string" ? error.code : "" });
    }
  });
}

// What an MCP tool returned, as a receipt. Text parts are joined, an object is
// written as JSON, and isError is a non-zero code.
function toolReceipt(value) {
  if (typeof value === "string") return { return_code: 0, stdout: value, stderr: "" };
  if (plain(value) && (typeof value.stdout === "string" || Number.isInteger(value.return_code))) {
    return { return_code: Number.isInteger(value.return_code) ? value.return_code : 0, stdout: String(value.stdout ?? ""), stderr: String(value.stderr ?? "") };
  }
  if (plain(value) && Array.isArray(value.content)) {
    const text = value.content.filter((part) => part?.type === "text" && typeof part.text === "string").map((part) => part.text).join("\n");
    return value.isError === true ? { return_code: 1, stdout: "", stderr: text } : { return_code: 0, stdout: text, stderr: "" };
  }
  let text = "";
  try {
    text = JSON.stringify(value ?? null);
  } catch {
    return { return_code: 1, stdout: "", stderr: "The tool result could not be written as JSON." };
  }
  return { return_code: 0, stdout: text, stderr: "" };
}

const EMPTY_GATE = Object.freeze({ action: null, action_class: null, trust: null, ownership: null });
const EMPTY_VERIFIER = Object.freeze({ called: false, reviewed: false, verdict: null, codes: [], rules: [] });

function gateSummary(decision) {
  return {
    action: decision?.action ?? null,
    action_class: decision?.actionClass ?? null,
    trust: decision?.trust ?? null,
    ownership: decision?.ownership ?? null,
  };
}

function verifierSummary(review, failed) {
  const fields = failed ? failedReviewFields() : reviewFields(review);
  return {
    called: fields.called === true,
    reviewed: fields.reviewed === true,
    verdict: fields.verdict ?? null,
    codes: Array.isArray(fields.codes) ? fields.codes.filter((item) => typeof item === "string").slice(0, 12) : [],
    rules: Array.isArray(fields.rules) ? fields.rules.filter((item) => typeof item === "string").slice(0, 12) : [],
  };
}

function sameWords(left, right) {
  return Array.isArray(left) && Array.isArray(right) && left.length === right.length && left.every((word, index) => word === right[index]);
}

// The two locks of one node. The gate must say read and allow. A shell command
// must also be one kubectl, oc, helm or kafka-* command with nothing in front
// of it, and the verifier must have checked it and said pass. The result is
// { ok: true, argv, ... } or { ok: false, stopReason, reason, ... }. Nothing runs here.
async function admit(node, context) {
  const isTool = node.tool !== null;
  const request = {
    kind: isTool ? "mcp-tool" : "command",
    hash: isTool ? hashToolCall(node.tool.name, node.tool.arguments) : hashRequest(node.command),
  };
  const refuse = (stopReason, reason, extra = {}) => ({ ok: false, stopReason, reason, request, decision: null, review: null, failed: false, ...extra });
  let decision;
  try {
    const registration = isTool
      ? verifyMcpRegistration(node.tool.name, {
        ...(context.mcpRoot !== undefined ? { root: context.mcpRoot } : {}),
        ...(context.mcpConfigFile !== undefined ? { mcpConfigFile: context.mcpConfigFile } : {}),
      })
      : undefined;
    decision = isTool
      ? enforceTool(node.tool.name, context.environments, { now: context.now, arguments: node.tool.arguments, registration })
      : enforceShell(node.command, context.environments, { now: context.now });
  } catch {
    return refuse("safety-abort", "The write gate could not classify the call.");
  }
  if (!plain(decision) || decision.actionClass !== "read" || decision.action !== "allow") {
    const word = typeof decision?.action === "string" ? decision.action : "no answer";
    const klass = typeof decision?.actionClass === "string" ? ` (${decision.actionClass})` : "";
    const why = typeof decision?.reason === "string" ? ` ${decision.reason}` : "";
    return refuse("safety-abort", `The write gate answered ${word}${klass}. A plan runs a call only when the gate says read and allow.${why}`, { decision: plain(decision) ? decision : null });
  }
  if (isTool) {
    if (!TOOL_NAME.test(node.tool.name)) return refuse("safety-abort", "Only an MCP read tool can be planned.", { decision });
    if (typeof context.runTool !== "function") return refuse("safety-abort", "No MCP tool runner is set, so the tool was not called.", { decision });
    return { ok: true, request, decision, review: null, failed: false, argv: null };
  }
  let argv = null;
  let words = null;
  try {
    const gated = gatedCommands(node.command);
    if (gated.length === 1) argv = gated[0];
    words = tokenize(node.command);
  } catch {
    argv = null;
  }
  if (!argv || !sameWords(words, argv) || !GATED_PROGRAM.test(argv[0])) {
    return refuse("verifier-abort", "The command is not one kubectl, oc, helm or kafka-* command with nothing in front of it, so the verifier cannot answer for it.", { decision });
  }
  let review;
  try {
    review = await context.verify(node.command);
  } catch {
    return refuse("verifier-abort", "The verifier could not be asked, so the command was not run.", { decision, failed: true });
  }
  if (!plain(review) || review.checked !== true || review.execute !== true || review.verdict !== "pass") {
    const verdict = typeof review?.verdict === "string" ? review.verdict : "none";
    return refuse("verifier-abort", `The verifier did not answer pass for the command (verdict ${verdict}), so it was not run.`, { decision, review: plain(review) ? review : null });
  }
  return { ok: true, request, decision, review, failed: false, argv };
}

async function auditNode(context, admission) {
  try {
    const original = admission.decision ?? { action: "block" };
    const placed = decisionFields(original);
    const written = await recordAudit(context.auditDir, {
      event: "gate",
      source: context.source,
      tool: "gate",
      correlationId: context.correlationId,
      requestKind: admission.request.kind,
      requestHash: admission.request.hash,
      ...placed,
      gate: { ...placed.gate, action: original.action },
      verifier: admission.failed ? failedReviewFields() : reviewFields(admission.review),
      service: serviceFields(admission.review),
      finalVerdict: admission.ok ? "allow" : (original.action === "allow" ? "block" : original.action),
      operator: "not-asked",
    }, new Date());
    return written.ok === true;
  } catch {
    return false;
  }
}

const OPEN_FLAGS = (constants.O_WRONLY ?? 0) | (constants.O_APPEND ?? 0) | (constants.O_CREAT ?? 0)
  | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0);

export function substitutionFile(dir, now = new Date()) {
  const at = now instanceof Date && Number.isFinite(now.getTime()) ? now : new Date();
  return path.join(dir, `substitutions-${at.toISOString().slice(0, 7)}.jsonl`);
}

async function appendLine(dir, line, now) {
  if (typeof dir !== "string" || dir === "") throw new Error("The audit directory is not set.");
  await mkdir(path.dirname(path.resolve(dir)), { recursive: true });
  try {
    await mkdir(dir, { mode: 0o700 });
  } catch (error) {
    if (error?.code !== "EEXIST") throw error;
  }
  const handle = await open(substitutionFile(dir, now), OPEN_FLAGS, 0o600);
  try {
    if (!(await handle.stat()).isFile()) throw new Error("The substitution file is not a regular file.");
    await handle.appendFile(`${line}\n`, "utf8");
  } finally {
    await handle.close();
  }
}

// The line as written. A line the scrubber would change, or one over the size
// bound, is replaced by its hashes and ids alone.
function guardedLine(record) {
  const line = JSON.stringify(record);
  if (scrubText(line) === line && bytes(line) <= MAX_RECORD_BYTES) return { line, record };
  const minimal = {
    schema: record.schema,
    timestamp: record.timestamp,
    correlation_id: record.correlation_id,
    plan_hash: record.plan_hash,
    node_id: record.node_id,
    step_index: record.step_index,
    request_hash: record.request_hash,
    receipt_hash: record.receipt_hash,
    evidence_label: record.evidence_label,
    withheld: ["record"],
  };
  return { line: JSON.stringify(minimal), record: minimal };
}

// One certified-native-substitution/v1 line. Never throws: { ok, record }.
// options: { timeoutMs, write } let a test shorten the bound or replace the writer.
export async function recordSubstitution(dir, record, now = new Date(), options = {}) {
  let timer = null;
  let written = null;
  try {
    const guarded = guardedLine(record);
    written = guarded.record;
    const write = typeof options?.write === "function" ? options.write : appendLine;
    const limit = Number.isFinite(options?.timeoutMs) && options.timeoutMs > 0 ? options.timeoutMs : AUDIT_TIMEOUT_MS;
    const bound = new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error("The substitution write timed out.")), limit);
    });
    const work = Promise.resolve().then(() => write(dir, guarded.line, now));
    work.catch(() => undefined);
    await Promise.race([work, bound]);
    return { ok: true, record: written };
  } catch {
    return { ok: false, record: written };
  } finally {
    clearTimeout(timer);
  }
}

function callbackId(hash, nodeId, stepIndex) {
  return `cb_${createHash("sha256").update(`${hash}\n${nodeId}\n${stepIndex}`, "utf8").digest("hex").slice(0, 16)}`;
}

function literalArguments(node, argv) {
  if (node.tool !== null) return scrubDeep({ tool: node.tool.name, arguments: node.tool.arguments });
  return scrubDeep({ command: node.command, argv });
}

function stoppedResult(base, stopReason, extra = {}) {
  return { ...base, ok: stopReason === "completed", stopReason, ...extra };
}

// Runs a plan. runtime:
//   environments     the list from config/clusters.json, or null
//   now              the gate's clock (a Date)
//   verifyExecution  (command) => review. Default: verifyGatedCommand, tool-execution
//   runCommand       (argv, { timeoutMs, env, cwd, maxBytes }) => { return_code, stdout, stderr }. Default: execFile, no shell
//   runTool          (name, arguments) => result. No default: without it a tool node is refused
//   limits, timeoutMs, auditDir, outboxDir, root, env, source, planSource, correlationId
// Returns { ok, stopReason, planHash, planSource, correlationId, failureClass,
// code, reason, receipts, notChecked, substitutions, audit }. Never throws.
export async function executeDiagnosticPlan(plan, runtime = {}) {
  const limits = resolveLimits(runtime.limits);
  const planSource = PLAN_SOURCES.includes(runtime.planSource) ? runtime.planSource : "harness";
  const correlationId = acceptId(runtime.correlationId, CORRELATION_ID) ?? newCorrelationId();
  const base = {
    ok: false,
    stopReason: "contract-violation",
    planHash: null,
    planSource,
    correlationId,
    failureClass: null,
    code: null,
    reason: "",
    receipts: [],
    notChecked: [],
    substitutions: 0,
    audit: { dir: null, written: 0, failed: 0 },
  };
  let checked;
  try {
    checked = validateDiagnosticPlan(plan, limits);
  } catch {
    checked = violation("plan-unreadable", "The plan could not be read.");
  }
  if (!checked.ok) {
    return { ...base, failureClass: checked.failureClass, code: checked.code, reason: checked.reason, notChecked: [{ nodeId: null, reason: `${checked.failureClass} (${checked.code}): ${checked.reason} No command was run.` }] };
  }
  try {
    return await runPlan(checked, { ...base, planHash: checked.planHash }, limits, runtime);
  } catch {
    return { ...base, planHash: checked.planHash, stopReason: "failure", failureClass: FAILURE_CLASS.NEEDS_HUMAN, reason: "The plan stopped on an error of the harness.", notChecked: [{ nodeId: null, reason: "The plan stopped on an error of the harness." }] };
  }
}

async function runPlan(checked, base, limits, runtime) {
  const env = runtime.env ?? process.env;
  const nodes = new Map(checked.plan.nodes.map((node) => [node.id, node]));
  const child = childSettings(env);
  const timeoutMs = Number.isInteger(runtime.timeoutMs) && runtime.timeoutMs > 0 ? Math.min(runtime.timeoutMs, MAX_COMMAND_TIMEOUT_MS) : DEFAULT_COMMAND_TIMEOUT_MS;
  const context = {
    environments: Array.isArray(runtime.environments) ? runtime.environments : null,
    now: runtime.now instanceof Date ? runtime.now : new Date(),
    verify: typeof runtime.verifyExecution === "function"
      ? runtime.verifyExecution
      : (command) => verifyGatedCommand(command, { gateContext: "tool-execution", ...(plain(runtime.verifierOptions) ? runtime.verifierOptions : {}) }),
    runCommand: typeof runtime.runCommand === "function" ? runtime.runCommand : runArgv,
    runTool: typeof runtime.runTool === "function" ? runtime.runTool : null,
    auditDir: substitutionAuditDir({ ...runtime, env }),
    source: typeof runtime.source === "string" ? runtime.source : "cli",
    correlationId: base.correlationId,
    ...(runtime.mcpRoot !== undefined ? { mcpRoot: runtime.mcpRoot } : {}),
    ...(runtime.mcpConfigFile !== undefined ? { mcpConfigFile: runtime.mcpConfigFile } : {}),
  };
  const result = { ...base, receipts: [], notChecked: [], audit: { dir: context.auditDir, written: 0, failed: 0 } };
  const count = (ok) => { if (ok) result.audit.written += 1; else result.audit.failed += 1; };
  const ran = new Set();
  const leftOut = (why) => {
    for (const node of checked.plan.nodes) {
      if (!ran.has(node.id) && !result.notChecked.some((item) => item.nodeId === node.id)) result.notChecked.push({ nodeId: node.id, reason: why });
    }
  };

  let node = nodes.get(checked.root);
  let previous = null;
  let total = 0;
  for (let stepIndex = 0; ; stepIndex += 1) {
    const admission = await admit(node, context);
    count(await auditNode(context, admission));
    if (!admission.ok) {
      const reason = scrubText(admission.reason).slice(0, 600);
      result.notChecked.push({ nodeId: node.id, reason: `Not run. ${reason}` });
      leftOut("Not run: the plan stopped before it.");
      return stoppedResult(result, admission.stopReason, { reason, abortedNode: node.id, gate: gateSummary(admission.decision) });
    }

    let raw;
    let thrown = null;
    try {
      raw = node.tool !== null
        ? toolReceipt(await context.runTool(node.tool.name, node.tool.arguments))
        : await context.runCommand(admission.argv, { timeoutMs, env: child.env, cwd: child.cwd, maxBytes: limits.maxReceiptBytes });
    } catch (error) {
      thrown = error;
      raw = { return_code: -1, stdout: "", stderr: String(error?.message ?? "The call failed.") };
    }
    ran.add(node.id);
    const room = Math.min(limits.maxReceiptBytes, limits.maxTotalPublicBytes - total);
    const { receipt, truncated } = publicReceipt(raw, room);
    total += receiptBytes(receipt);
    const hash = receiptHash(receipt);
    let failure = null;
    if (receipt.return_code !== 0 || thrown) {
      failure = thrown
        ? classifyThrown(thrown)
        : classifyFailure({ exitCode: receipt.return_code, message: receipt.stderr, timedOut: raw?.timedOut === true, code: typeof raw?.errorCode === "string" ? raw.errorCode : "" });
    }
    const entry = {
      nodeId: node.id,
      stepIndex,
      kind: admission.request.kind,
      literal: node.tool !== null ? scrubText(`${node.tool.name} ${canonicalJson(node.tool.arguments)}`) : scrubText(node.command),
      receipt,
      receiptHash: hash,
      truncated,
      failureClass: failure?.class ?? null,
      substituted: previous !== null,
    };
    result.receipts.push(entry);

    const record = {
      schema: SUBSTITUTION_SCHEMA,
      timestamp: new Date().toISOString(),
      correlation_id: context.correlationId,
      plan_hash: checked.planHash,
      plan_source: result.planSource,
      node_id: node.id,
      step_index: stepIndex,
      predecessor_node_id: previous?.nodeId ?? null,
      predecessor_receipt_hash: previous?.receiptHash ?? null,
      omitted_callback_id: previous ? callbackId(checked.planHash, node.id, stepIndex) : null,
      request_kind: admission.request.kind,
      request_hash: admission.request.hash,
      literal_arguments: literalArguments(node, admission.argv),
      receipt_hash: hash,
      guard: node.guard === null ? null : scrubDeep(node.guard),
      guard_matched: previous ? true : null,
      gate: admission.decision ? gateSummary(admission.decision) : { ...EMPTY_GATE },
      verifier: node.tool !== null ? { ...EMPTY_VERIFIER } : verifierSummary(admission.review, false),
      ontology: { version: ONTOLOGY_PIN.version, git_commit: ONTOLOGY_PIN.git_commit, bundle_digest: ONTOLOGY_PIN.bundle_digest },
      verifier_commit: VERIFIER_COMMIT,
      service: serviceFields(admission.review),
      evidence_label: "Observed",
    };
    count((await recordSubstitution(context.auditDir, record, new Date(), runtime.substitutionWrite ? { write: runtime.substitutionWrite } : {})).ok);
    if (previous) result.substitutions += 1;

    if (failure && (failure.class === FAILURE_CLASS.NEEDS_HUMAN || failure.class === FAILURE_CLASS.CONTRACT_VIOLATION)) {
      leftOut(`Not run: node ${node.id} failed (${failure.class}).`);
      return stoppedResult(result, "failure", { failureClass: failure.class, reason: `Node ${node.id} failed with exit code ${receipt.return_code} (${failure.class}).` });
    }

    const successors = (checked.children.get(node.id) ?? []).map((id) => nodes.get(id));
    if (successors.length === 0) return stoppedResult(result, "completed");
    // A guard over output that was cut proves nothing, so none is evaluated.
    if (truncated) {
      leftOut(`Not run: the output of node ${node.id} was cut at the byte bound, so no guard was evaluated on it.`);
      return stoppedResult(result, "byte-cap", { reason: `The output of node ${node.id} was cut at the byte bound.` });
    }
    const holding = successors.filter((next) => evaluateGuard(next.guard, receipt));
    if (holding.length === 0) {
      leftOut(`Not run: no guard held after node ${node.id} (exit code ${receipt.return_code}).`);
      return stoppedResult(result, "guard-miss", { reason: `No successor's guard held after node ${node.id}.` });
    }
    if (holding.length > 1) {
      leftOut(`Not run: ${holding.length} guards held after node ${node.id}, and the harness does not choose between branches.`);
      return stoppedResult(result, "ambiguous-branch", { reason: `${holding.length} successors' guards held after node ${node.id}.` });
    }
    if (stepIndex + 1 >= limits.maxSteps) {
      leftOut(`Not run: the plan reached its bound of ${limits.maxSteps} steps.`);
      return stoppedResult(result, "step-cap", { reason: `The plan reached its bound of ${limits.maxSteps} steps.` });
    }
    if (total >= limits.maxTotalPublicBytes) {
      leftOut(`Not run: the plan reached its bound of ${limits.maxTotalPublicBytes} bytes of output.`);
      return stoppedResult(result, "byte-cap", { reason: `The plan reached its bound of ${limits.maxTotalPublicBytes} bytes of output.` });
    }
    previous = entry;
    node = holding[0];
  }
}

// ---- what goes back to the model or the operator ----------------------------------------------------

function indented(text) {
  return text.split("\n").map((line) => `    ${line}`).join("\n");
}

// The receipts under Observed, and everything that did not run under Not
// checked. The text holds only scrubbed output and scrubbed commands.
export function formatDiagnosticReceipts(result) {
  const found = plain(result) ? result : {};
  const receipts = Array.isArray(found.receipts) ? found.receipts : [];
  const notChecked = Array.isArray(found.notChecked) ? found.notChecked : [];
  const stop = STOP_REASONS.includes(found.stopReason) ? found.stopReason : "contract-violation";
  const head = [
    `Kafka SRE diagnostic plan${typeof found.planHash === "string" ? ` ${found.planHash.slice(0, 19)}` : ""}: ${receipts.length} read-only step${receipts.length === 1 ? "" : "s"} run, ${found.substitutions ?? 0} without a model round-trip. Stopped: ${stop}.`,
  ];
  if (typeof found.failureClass === "string" && found.failureClass) head.push(`Failure class: ${found.failureClass}${found.code ? ` (${found.code})` : ""}.`);
  const lines = [...head, "", "Observed"];
  if (receipts.length === 0) lines.push("- Nothing. No command was run.");
  for (const item of receipts) {
    const receipt = item.receipt ?? {};
    lines.push(`- Step ${item.stepIndex + 1}, node ${item.nodeId}: ${scrubText(String(item.literal ?? ""))}`);
    lines.push(`  exit code ${receipt.return_code}${item.failureClass ? `, ${item.failureClass}` : ""}${item.truncated ? ", output cut at the byte bound" : ""}, receipt ${String(item.receiptHash ?? "").slice(0, 19)}`);
    const stdout = scrubText(String(receipt.stdout ?? "")).replace(/\s+$/, "");
    const stderr = scrubText(String(receipt.stderr ?? "")).replace(/\s+$/, "");
    if (stdout) lines.push("  stdout:", indented(stdout));
    if (stderr) lines.push("  stderr:", indented(stderr));
    if (!stdout && !stderr) lines.push("  no output");
  }
  lines.push("", "Not checked");
  if (notChecked.length === 0) lines.push("- Nothing was left out: every node on the path ran.");
  for (const item of notChecked) {
    lines.push(`- ${item.nodeId ? `Node ${item.nodeId}: ` : ""}${scrubText(String(item.reason ?? ""))}`);
  }
  return lines.join("\n");
}
