// Several options in one question. A reply, or a file, may carry one
// <ASK_OPTIONS> block: a question and one to five candidate options, each a
// command, a manifest, or a tool call. Nothing in the block is taken on its
// word and nothing in it is run. Every option goes through the write gate and,
// where the gate would let it on, the loopback verifier. An option that either
// refuses is pinned at Risk 100% and Solves 0% and cannot be chosen. The rest
// are scored and ranked by src/option-scorer.mjs.
//
// The block says what the options are. It cannot say what was observed, which
// gate word an option has, or that an option is read-only: those fields are
// refused, and the harness works each of them out itself.
//
// This module runs no command. The network calls it makes are the loopback
// verifier's, and the scorer's own when a model backend is set. The only files
// read are the scorer's: the decisions and episodes of the environment each
// option is about, when a caller names a memory folder.

import { enforceShell, enforceTool } from "./environments.mjs";
import { planChecks } from "./evidence.mjs";
import { decideProposal } from "./gitops.mjs";
import { traceEnvironment, traceEnvironmentFor } from "./memory-traces.mjs";
import { formatAskOptionScore, optionTargets, scoreAskOptions } from "./option-scorer.mjs";
import { gatedCommands, tokenize } from "./policy.mjs";
import { scrubText } from "./scrub.mjs";
import { verifyGatedCommand } from "./verifier-execution.mjs";
import { scrubClaims } from "./verifier-proposals.mjs";
import { callVerifier, outcomeSentence } from "./verifier.mjs";

export const ASK_OPTIONS_TAG = "ASK_OPTIONS";
export const MAX_ASK_OPTIONS_BYTES = 16384;
export const MAX_ASK_OPTIONS = 5;
export const ASK_OPTIONS_KEYS = Object.freeze(["question", "symptom", "requiredCollectors", "options"]);
export const ASK_OPTION_KEYS = Object.freeze(["label", "summary", "command", "manifest_yaml", "tool", "observes"]);
// What only the harness may say. A block that carries one of these is refused whole.
export const ASK_OPTIONS_FORBIDDEN_KEYS = Object.freeze(["observedCollectors", "decisionAction", "action", "readOnly", "allowRemote"]);
export const BLOCKED_MARK = "[BLOCKED — not selectable]";
export const OPTION_PROPOSAL_PATH = "proposals/option.yaml";

const OPEN_TAG = `<${ASK_OPTIONS_TAG}>`;
const CLOSE_TAG = `</${ASK_OPTIONS_TAG}>`;
const NOTE_PREFIX = "Kafka SRE option check:";
const REFUSALS = new Set(["deny", "redirect", "block"]);
const OPERATIONS = ["command", "manifest_yaml", "tool"];
const SYMPTOM = /^ksre:symptom\/[a-z0-9][a-z0-9-]{0,100}$/;
const COLLECTOR = /^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,79}$/;
const TOOL_NAME = /^[A-Za-z0-9_][A-Za-z0-9_.:-]{0,199}$/;
const MAX_COLLECTORS = 20;
const MAX_LABEL_CHARS = 200;
const MAX_TEXT_CHARS = 400;
const MAX_COMMAND_CHARS = 4000;
const MAX_DEPTH = 12;
const MAX_MEMBERS = 5000;
// Pi's own tools that only read.
const PI_READ_TOOLS = new Set(["read", "grep", "find", "ls"]);
// Words that make a find act: it deletes, writes a file, or runs a program.
const FIND_ACTION = /^-(?:exec|execdir|ok|okdir|delete|fls|fprint|fprint0|fprintf)$/;

// True for the id of a symptom, as a block's "symptom" and --symptom take it.
export function isSymptomId(value) {
  return typeof value === "string" && SYMPTOM.test(value);
}

function isObject(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function unique(list) {
  return [...new Set((Array.isArray(list) ? list : []).filter((item) => typeof item === "string" && item !== ""))];
}

function bytes(text) {
  return Buffer.byteLength(text, "utf8");
}

function countOf(text, needle) {
  let count = 0;
  for (let at = text.indexOf(needle); at !== -1; at = text.indexOf(needle, at + needle.length)) count += 1;
  return count;
}

// One line, with no credential shape in it.
function oneLine(value, max = 240) {
  const text = scrubText(String(value ?? "")).replace(/\s+/g, " ").trim();
  return text.length > max ? `${text.slice(0, max - 3)}...` : text;
}

// Text the model wrote, as it may be shown: a verifier stamp or a score it
// wrote itself is rewritten first, so a label cannot pass for a score line.
function shownText(value, max) {
  return oneLine(scrubClaims(String(value ?? "")), max);
}

function refuse(code, reason) {
  return { ok: false, code, reason };
}

// ---- reading the block ------------------------------------------------------------------------------------

// A copy of plain data, made from descriptors so no getter is called. Throws
// for anything else: a class instance, a function, a symbol key, a getter, a
// setter, a property that is not enumerable, a list with a gap, a number that
// is not finite, or a structure that is too deep or too large.
function plainCopy(value, state = { members: 0 }, depth = 0) {
  if (depth > MAX_DEPTH) throw new Error("too deep");
  if (value === null || typeof value === "string" || typeof value === "boolean") return value;
  if (typeof value === "number") {
    if (!Number.isFinite(value)) throw new Error("not a finite number");
    return value;
  }
  if (typeof value !== "object") throw new Error("not plain data");
  const list = Array.isArray(value);
  if (!list) {
    const proto = Object.getPrototypeOf(value);
    if (proto !== Object.prototype && proto !== null) throw new Error("not a plain object");
  }
  const keys = Reflect.ownKeys(value);
  state.members += keys.length;
  if (state.members > MAX_MEMBERS) throw new Error("too large");
  const out = list ? [] : {};
  let length = null;
  let elements = 0;
  for (const key of keys) {
    if (typeof key !== "string") throw new Error("symbol key");
    const d = Object.getOwnPropertyDescriptor(value, key);
    if (!d || d.get !== undefined || d.set !== undefined || !Object.hasOwn(d, "value")) throw new Error("accessor");
    if (list && key === "length") {
      length = d.value;
      continue;
    }
    if (!d.enumerable || (list && key !== String(elements))) throw new Error("not enumerable");
    elements += 1;
    // Not an assignment: a property called __proto__ stays a property.
    Object.defineProperty(out, key, { value: plainCopy(d.value, state, depth + 1), enumerable: true, writable: true, configurable: true });
  }
  if (list && length !== elements) throw new Error("sparse list");
  return out;
}

function collectorList(value, name) {
  if (!Array.isArray(value) || value.length > MAX_COLLECTORS || value.some((item) => typeof item !== "string" || !COLLECTOR.test(item))) {
    return { problem: `"${name}" must be a list of at most ${MAX_COLLECTORS} collector ids.` };
  }
  return { list: unique(value) };
}

function fieldProblem(keys, allowed, where) {
  for (const key of keys) {
    if (ASK_OPTIONS_FORBIDDEN_KEYS.includes(key)) {
      return refuse("forbidden-field", `${where} carries "${key}". Only the harness says what was observed, which gate word an option has, and what is read-only.`);
    }
    if (!allowed.includes(key)) return refuse("unknown-field", `${where} has a field that is not one of: ${allowed.join(", ")}.`);
  }
  return null;
}

function checkOption(raw, position) {
  const where = `Option ${position + 1}`;
  if (!isObject(raw)) return refuse("malformed-option", `${where} is not an object.`);
  const problem = fieldProblem(Object.keys(raw), ASK_OPTION_KEYS, where);
  if (problem) return problem;
  if (typeof raw.label !== "string" || raw.label.trim() === "" || raw.label.length > MAX_LABEL_CHARS) {
    return refuse("malformed-option", `${where} needs a "label" of 1 to ${MAX_LABEL_CHARS} characters.`);
  }
  if (raw.summary !== undefined && (typeof raw.summary !== "string" || raw.summary.length > MAX_TEXT_CHARS)) {
    return refuse("malformed-option", `${where}: "summary" must be text of at most ${MAX_TEXT_CHARS} characters.`);
  }
  const given = OPERATIONS.filter((name) => Object.hasOwn(raw, name));
  if (given.length !== 1) return refuse("malformed-option", `${where} needs exactly one of: ${OPERATIONS.join(", ")}.`);
  const option = { label: raw.label };
  if (raw.summary !== undefined) option.summary = raw.summary;
  if (given[0] === "command") {
    if (typeof raw.command !== "string" || raw.command.trim() === "" || raw.command.length > MAX_COMMAND_CHARS) {
      return refuse("malformed-option", `${where}: "command" must be one command line of at most ${MAX_COMMAND_CHARS} characters.`);
    }
    option.command = raw.command.trim();
  } else if (given[0] === "manifest_yaml") {
    if (typeof raw.manifest_yaml !== "string" || raw.manifest_yaml.trim() === "") {
      return refuse("malformed-option", `${where}: "manifest_yaml" must be the text of a manifest.`);
    }
    option.manifest_yaml = raw.manifest_yaml;
  } else {
    const tool = raw.tool;
    if (!isObject(tool) || Object.keys(tool).some((key) => key !== "name" && key !== "arguments")) {
      return refuse("malformed-option", `${where}: "tool" must be { name, arguments } and nothing else.`);
    }
    if (typeof tool.name !== "string" || !TOOL_NAME.test(tool.name)) return refuse("malformed-option", `${where}: "tool" needs a tool name.`);
    if (tool.arguments !== undefined && !isObject(tool.arguments)) return refuse("malformed-option", `${where}: the tool's "arguments" must be an object.`);
    option.tool = tool.arguments === undefined ? { name: tool.name } : { name: tool.name, arguments: tool.arguments };
  }
  if (raw.observes !== undefined) {
    const observes = collectorList(raw.observes, "observes");
    if (observes.problem) return refuse("malformed-option", `${where}: ${observes.problem}`);
    option.observes = observes.list;
  }
  return { ok: true, option };
}

// The request of a block, checked: { ok: true, request } with request
// { question, symptom, requiredCollectors, options }, or { ok: false, code,
// reason }. A field the block did not give is left out, so a request that is
// checked again reads the same. The request is a copy, so the caller's object
// is never read again.
export function validateAskOptions(raw) {
  let copy;
  try {
    copy = plainCopy(raw);
  } catch {
    return refuse("not-plain-data", "The option block is not plain JSON data, or it is too deep or too large.");
  }
  if (!isObject(copy)) return refuse("malformed-block", "The option block must be a JSON object.");
  const problem = fieldProblem(Object.keys(copy), ASK_OPTIONS_KEYS, "The option block");
  if (problem) return problem;
  if (copy.question !== undefined && (typeof copy.question !== "string" || copy.question.length > MAX_TEXT_CHARS)) {
    return refuse("malformed-block", `"question" must be text of at most ${MAX_TEXT_CHARS} characters.`);
  }
  if (copy.symptom !== undefined && (typeof copy.symptom !== "string" || !SYMPTOM.test(copy.symptom))) {
    return refuse("malformed-block", '"symptom" must be a ksre:symptom id.');
  }
  const request = {};
  if (copy.question !== undefined) request.question = copy.question;
  if (copy.symptom !== undefined) request.symptom = copy.symptom;
  if (copy.requiredCollectors !== undefined) {
    const required = collectorList(copy.requiredCollectors, "requiredCollectors");
    if (required.problem) return refuse("malformed-block", required.problem);
    request.requiredCollectors = required.list;
  }
  if (!Array.isArray(copy.options) || copy.options.length < 1 || copy.options.length > MAX_ASK_OPTIONS) {
    return refuse("malformed-block", `"options" must be a list of 1 to ${MAX_ASK_OPTIONS} options.`);
  }
  const options = [];
  for (let position = 0; position < copy.options.length; position += 1) {
    const checked = checkOption(copy.options[position], position);
    if (!checked.ok) return checked;
    options.push(checked.option);
  }
  request.options = options;
  return { ok: true, request };
}

// { found: false } when the text holds no block. Otherwise found is true and
// the rest is what validateAskOptions returns, or a refusal for a second block,
// a block that is not closed once, a block over the size bound, or text that
// is not JSON. Nothing is checked or run here.
export function extractAskOptions(text) {
  const body = typeof text === "string" ? text : "";
  const opens = countOf(body, OPEN_TAG);
  if (opens === 0) return { found: false };
  const refused = (code, reason) => ({ found: true, ...refuse(code, reason) });
  if (opens > 1) return refused("multiple-blocks", "The reply holds more than one option block. One block is read for one reply.");
  const start = body.indexOf(OPEN_TAG) + OPEN_TAG.length;
  const end = body.indexOf(CLOSE_TAG, start);
  if (end === -1 || countOf(body, CLOSE_TAG) !== 1) return refused("unterminated-block", "The option block is not closed once.");
  let inner = body.slice(start, end);
  if (bytes(inner) > MAX_ASK_OPTIONS_BYTES) return refused("oversized-block", `The option block is longer than ${MAX_ASK_OPTIONS_BYTES} bytes.`);
  inner = inner.trim();
  const fenced = /^```(?:json)?[ \t]*\r?\n([\s\S]*?)\r?\n```$/.exec(inner);
  if (fenced) inner = fenced[1].trim();
  let parsed;
  try {
    parsed = JSON.parse(inner);
  } catch {
    return refused("malformed-json", "The option block is not JSON.");
  }
  return { found: true, ...validateAskOptions(parsed) };
}

const FENCED_BLOCK = new RegExp(`\`\`\`[A-Za-z0-9_-]*[ \\t]*\\r?\\n[ \\t]*${OPEN_TAG}[\\s\\S]*?${CLOSE_TAG}[ \\t]*\\r?\\n[ \\t]*\`\`\``, "g");
const BARE_BLOCK = new RegExp(`${OPEN_TAG}[\\s\\S]*?${CLOSE_TAG}`, "g");

// The text without its option blocks, each from its opening tag to its closing
// tag, and without a code fence that held only a block. A tag that is never
// closed is left where it is.
export function stripAskOptions(text) {
  const body = typeof text === "string" ? text : "";
  if (!body.includes(OPEN_TAG)) return body;
  return body.replace(FENCED_BLOCK, "").replace(BARE_BLOCK, "").replace(/\n{3,}/g, "\n\n").trim();
}

// ---- checking one option ----------------------------------------------------------------------------------

// viaVerifier says whether the verifier itself answered for this option. It is
// false for an option the write gate refused, for one the harness refused
// before the verifier was asked, and for one whose request to the verifier
// failed.
function refusedCheck(kind, label, word, reason, viaVerifier = false, environment = "") {
  return {
    kind,
    // The one environment the write gate resolved for the option, or "". It is for the
    // option-eval record alone: a refused option is still scored from its word and reads no memory.
    environment: typeof environment === "string" ? environment : "",
    word: REFUSALS.has(word) ? word : "block",
    refused: true,
    verified: false,
    viaVerifier,
    reason: typeof reason === "string" && reason !== "" ? reason : "The option was refused.",
    shows: "",
    // A refused option is scored from its word alone: none of its text is read, and no backend is asked.
    scored: { kind, label, decisionAction: REFUSALS.has(word) ? word : "block" },
  };
}

// Whether the verifier itself answered for a checked command. A review can be
// checked without that. The harness refuses some commands before it sends
// anything (a server dry run, a kustomize directory, a credential in the
// arguments). It refuses others itself after the verifier passed the command
// line (a manifest or config file it cannot read). And a request that was sent
// can fail (no connection, a timeout, a status that is not 200, a body that is
// not the envelope). None of these is the verifier's answer on the option. A review that reports
// neither sent nor service is a caller's own short answer, and it counts when
// it is checked and names no failure.
function answeredByVerifier(review) {
  if (!isObject(review) || review.checked !== true) return false;
  if (review.failureMode) return false;
  if (!("sent" in review) && !("service" in review)) return true;
  return review.sent === true && review.local !== true && review.envelope?.result?.failure_mode === undefined;
}

const RULE_NAME = /^[a-z][a-z0-9:/-]{0,79}$/;

// The refusal words for a checked command the verifier did not answer for.
// They never say the verifier checked it.
function notAnswered(review) {
  const rules = (Array.isArray(review.rules) ? review.rules : []).filter((rule) => typeof rule === "string" && RULE_NAME.test(rule));
  const named = rules.length > 0 ? ` Rules: ${rules.join(", ")}.` : "";
  if (rules.includes("verifier:rule/verifier-unreachable")) return "The verifier could not be reached, so the command is refused without a verifier answer.";
  if (review.failureMode || review.envelope?.result?.failure_mode !== undefined) {
    return `The verifier gave no usable answer on the command, so it is refused without a verifier answer.${named}`;
  }
  if (review.sent === true) return `The harness refused the command on this machine after the verifier's reply, so the refusal is the harness's own and not the verifier's.${named}`;
  return `The harness refused the command on this machine before the verifier was asked.${named}`;
}

// The words for a command the verifier answered for and did not pass. An
// observed precondition failure, mixed evidence and an outstanding human
// approval each say what they are, so the Gate line never reads as a missing
// read-only check when none is missing. escalate is refused like repair and
// block: an approval the verifier asks for is a person's to give outside this
// menu, and the option stays out of it.
function verifierRefusal(review) {
  const reason = typeof review.reason === "string" && review.reason !== "" ? review.reason : "The verifier did not pass the command.";
  const said = outcomeSentence(review);
  return said !== "" && !reason.includes(said) ? `${reason} ${said}` : reason;
}

async function checkCommand(option, label, runtime) {
  let decision;
  try {
    decision = enforceShell(option.command, runtime.environments, { now: runtime.now });
  } catch {
    return refusedCheck("command", label, "block", "The write gate could not classify the command, so it is refused.");
  }
  const word = decision?.action;
  // The one environment the command is about, for the memory of that environment and for the
  // record of this option. A refused command has one too, when the gate resolved it.
  const environment = traceEnvironmentFor(decision, option.command, runtime.environments);
  if (word !== "allow" && word !== "ask") return refusedCheck("command", label, word, decision?.reason, false, environment);
  let review;
  try {
    review = await runtime.verify(option.command);
  } catch {
    return refusedCheck("command", label, "block", "The verifier check failed, so the command is refused.", false, environment);
  }
  if (!isObject(review) || typeof review.checked !== "boolean") {
    return refusedCheck("command", label, "block", "The verifier's answer could not be read, so the command is refused.", false, environment);
  }
  const answered = answeredByVerifier(review);
  if (review.checked && !answered) return refusedCheck("command", label, "block", notAnswered(review), false, environment);
  if (review.checked && review.execute !== true) {
    return refusedCheck("command", label, "block", verifierRefusal(review), answered, environment);
  }
  // A checked command is verified by a pass verdict and by nothing else. A
  // warn, a repair, an escalate, or no verdict at all is a refusal here, even
  // when the answer says the command may run.
  if (review.checked && review.verdict !== "pass") {
    const said = typeof review.verdict === "string" && /^[a-z-]{1,20}$/.test(review.verdict) ? `verdict ${review.verdict}` : "no verdict";
    return refusedCheck("command", label, "block", `The verifier checked the command and answered ${said}, not pass, so it is refused.`, answered, environment);
  }
  const read = word === "allow" && decision.kind === "read";
  if (!review.checked && !read) return refusedCheck("command", label, "block", "The verifier did not check this change, so it is refused.", false, environment);
  // Here review.checked means a pass verdict. Only a read the gate allows and
  // the verifier passes may say which collectors it observes.
  const verified = review.checked === true;
  const scored = { kind: "command", label, command: option.command, decisionAction: word };
  if (read && verified && option.observes) scored.observes = option.observes;
  return {
    kind: "command",
    word,
    refused: false,
    verified,
    viaVerifier: verified && answered,
    reason: decision.reason ?? "",
    shows: `Command: ${option.command}`,
    scored,
    environment,
  };
}

async function checkManifest(option, label, runtime) {
  const environments = Array.isArray(runtime.environments) ? runtime.environments : [];
  const target = runtime.environmentName || (environments.length === 1 ? environments[0].name : "");
  if (!target) {
    return refusedCheck("manifest", label, "deny", "The manifest names no single environment, so there is no ownership evidence for it.");
  }
  let decision;
  try {
    decision = await decideProposal({
      cluster: target,
      proposed: option.manifest_yaml,
      base: null,
      path: OPTION_PROPOSAL_PATH,
      environments,
      judgeConfig: { enabled: false },
    }, { now: runtime.now, verifier: runtime.verifierOptions });
  } catch {
    return refusedCheck("manifest", label, "block", "The proposal could not be checked, so it is refused.");
  }
  if (decision?.word !== "allow" || decision.verified !== true) {
    // A decision carries a verification from the stage that asks the verifier,
    // whether or not an answer came back. Only a request that was sent and
    // that failed in no way is an answer from the verifier.
    const verification = decision?.verification;
    const answered = Boolean(isObject(verification) && verification.called === true && !verification.failureMode);
    // A proposal for an environment the config does not hold is about no environment.
    return refusedCheck("manifest", label, decision?.word, decision?.reason, answered, decision?.environment?.matched === true ? traceEnvironment(target) : "");
  }
  const targets = (Array.isArray(decision.targets) ? decision.targets : []).map((item) => `${item.kind} ${item.name}`).join("; ");
  const scored = { kind: "gitops-proposal", proposed: option.manifest_yaml, label };
  if (option.summary !== undefined) scored.summary = option.summary;
  return {
    kind: "manifest",
    word: "allow",
    refused: false,
    verified: true,
    viaVerifier: true,
    reason: "The manifest passed the verifier as a proposal for the GitOps repository. Nothing is applied.",
    shows: `Manifest: ${targets || "one proposal"} on ${target}, through a pull request only`,
    scored,
    environment: traceEnvironment(target),
  };
}

// True when a find tool call carries a word that deletes, writes a file, or runs a program.
function findActs(value, depth = 0) {
  if (typeof value === "string") return value.split(/\s+/).some((word) => FIND_ACTION.test(word));
  if (depth > MAX_DEPTH || value === null || typeof value !== "object") return false;
  if (Array.isArray(value)) return value.some((item) => findActs(item, depth + 1));
  return Object.entries(value).some(([key, item]) => FIND_ACTION.test(key) || findActs(item, depth + 1));
}

function checkTool(option, label, runtime) {
  const { name } = option.tool;
  const input = option.tool.arguments;
  const shows = `Tool: ${name}`;
  const scoredWith = (kind, word) => {
    const scored = { kind, label, toolName: name, decisionAction: word };
    if (input !== undefined) scored.input = input;
    return scored;
  };
  if (name.startsWith("mcp__")) {
    let decision;
    try {
      decision = enforceTool(name, runtime.environments, { now: runtime.now, arguments: input });
    } catch {
      return refusedCheck("tool", label, "block", "The write gate could not classify the tool call, so it is refused.");
    }
    const word = decision?.action;
    const environment = traceEnvironmentFor(decision, undefined, runtime.environments);
    if (word !== "allow" && word !== "ask") return refusedCheck("tool", label, word, decision?.reason, false, environment);
    return {
      kind: "tool",
      word,
      refused: false,
      verified: false,
      reason: decision.reason ?? "",
      shows,
      scored: scoredWith("mcp-tool", word),
      environment,
    };
  }
  if (PI_READ_TOOLS.has(name)) {
    if (name === "find" && findActs(input)) return refusedCheck("tool", label, "block", "A find that deletes, writes a file or runs a program is not a read, so it is refused.");
    return { kind: "tool", word: "allow", refused: false, verified: false, reason: `The ${name} tool only reads.`, shows, scored: scoredWith("file-tool", "allow") };
  }
  return {
    kind: "tool",
    word: "ask",
    refused: false,
    verified: false,
    reason: `The ${name} tool changes a file, or is not one the write gate knows. It runs only when the operator approves it.`,
    shows,
    scored: scoredWith("file-tool", "ask"),
  };
}

// ---- the required checks of a symptom ---------------------------------------------------------------------

// The read-only collectors plan_diagnostics names for a symptom, or why they
// are not known. Anything short of a pass that names a collector is a refusal:
// scoring with no required check would read as if every check had been made.
export async function plannedCollectors(symptom, verifierOptions = {}) {
  if (typeof symptom !== "string" || !SYMPTOM.test(symptom)) return refuse("plan-unavailable", "The symptom is not a ksre:symptom id.");
  let reply = null;
  try {
    reply = await callVerifier("plan_diagnostics", { symptom }, verifierOptions);
  } catch {
    reply = null;
  }
  const verdict = reply?.envelope?.result?.verdict;
  if (verdict !== "pass") {
    // A reply with no HTTP status was written by the client itself: nothing answered.
    const why = typeof reply?.status === "number" ? `it answered ${typeof verdict === "string" ? oneLine(verdict, 20) : "nothing usable"}` : "the verifier was not reached";
    return refuse("plan-unavailable", `plan_diagnostics did not pass for the symptom (${why}), so the required read-only checks are not known. Start the verifier and ask again.`);
  }
  const { checks } = planChecks(reply.envelope);
  if (checks.length === 0) {
    return refuse("plan-unavailable", "plan_diagnostics named no read-only collector for the symptom, so the required read-only checks are not known.");
  }
  return { ok: true, checks };
}

// ---- what a verified read is evidence for -----------------------------------------------------------------

// A diagnose receipt says what was read: one environment, one namespace, and
// for a collector that takes a parameter, one topic, broker, consumer group or
// subject. An option about something else was not observed by that read, so it
// is not credited with it. Everything below reads what the option itself names
// and nothing a caller says about it.

const BROKER_POD = /-(?:broker|kafka)-(\d{1,4})$/;
const POD_ORDINAL = /-(\d{1,4})$/;
const TOPIC_KINDS = new Set(["kafkatopic"]);
const GROUP_KINDS = new Set(["kafkaconsumergroup", "kafkaconsumergroups"]);
const TOOL_SCOPE_KEYS = Object.freeze({
  topic: "topics", topicName: "topics", topic_name: "topics",
  group: "groups", groupId: "groups", group_id: "groups",
  subject: "subjects",
  broker: "brokers", brokerId: "brokers", broker_id: "brokers",
});

// Every value of a flag in a word list: `--flag value` and `--flag=value`.
function flagValues(tokens, names) {
  const out = [];
  for (let i = 0; i < tokens.length; i += 1) {
    const token = String(tokens[i]);
    if (token === "--") break;
    for (const name of names) {
      if (token === name) out.push(tokens[i + 1] === undefined ? "" : String(tokens[i + 1]));
      else if (token.startsWith(`${name}=`)) out.push(token.slice(name.length + 1));
    }
  }
  return out;
}

// The namespaces a command names: -n ns, -n=ns, -nns, --namespace ns, --namespace=ns.
function commandNamespaces(tokens) {
  const out = flagValues(tokens, ["-n", "--namespace"]);
  for (const raw of tokens) {
    const token = String(raw);
    if (token === "--") break;
    if (/^-n[^=-]/.test(token)) out.push(token.slice(2));
  }
  return out;
}

function commandWords(command) {
  let gated = [];
  try {
    gated = gatedCommands(command);
  } catch {
    gated = [];
  }
  if (gated.length > 0) return gated;
  try {
    return [tokenize(command)];
  } catch {
    return [String(command).split(/\s+/).filter(Boolean)];
  }
}

function brokerOf(value) {
  const text = String(value ?? "");
  return /^(?:0|[1-9][0-9]{0,3})$/.test(text) ? Number(text) : null;
}

// What one option names, each as it was written: the namespaces, and the
// topics, brokers, consumer groups and subjects. An empty set says the option
// names none of that kind, which is not the same as naming another one.
export function optionEvidenceTargets(option) {
  const found = { namespaces: new Set(), topics: new Set(), brokers: new Set(), groups: new Set(), subjects: new Set() };
  const raw = isObject(option) ? option : {};
  const addBroker = (value) => {
    const id = brokerOf(value);
    if (id !== null) found.brokers.add(id);
  };
  const put = (kind, value) => {
    if (kind === "brokers") addBroker(value);
    else if (typeof value === "string" && value !== "") found[kind].add(value);
  };
  let shape = {};
  if (typeof raw.command === "string") {
    shape = { command: raw.command };
    for (const tokens of commandWords(raw.command)) {
      for (const value of commandNamespaces(tokens)) found.namespaces.add(value);
      for (const value of flagValues(tokens, ["--topic"])) put("topics", value);
      for (const value of flagValues(tokens, ["--group"])) put("groups", value);
      for (const value of flagValues(tokens, ["--subject"])) put("subjects", value);
      for (const value of flagValues(tokens, ["--broker-id", "--broker"])) addBroker(value);
    }
  } else if (typeof raw.manifest_yaml === "string") {
    shape = { proposed: raw.manifest_yaml };
    for (const doc of raw.manifest_yaml.split(/^---[ \t]*$/m).slice(0, 40)) {
      if (!/^kind[ \t]*:[ \t]*["']?KafkaTopic\b/m.test(doc)) continue;
      const named = /^[ \t]+topicName[ \t]*:[ \t]*["']?([^"'\s#]+)/m.exec(doc)?.[1];
      if (named) put("topics", named);
    }
  } else if (isObject(raw.tool)) {
    shape = { toolName: raw.tool.name, ...(isObject(raw.tool.arguments) ? { input: raw.tool.arguments } : {}) };
    const input = isObject(raw.tool.arguments) ? raw.tool.arguments : {};
    for (const [key, kind] of Object.entries(TOOL_SCOPE_KEYS)) {
      if (!Object.hasOwn(input, key)) continue;
      const value = input[key];
      put(kind, typeof value === "number" ? String(value) : value);
    }
    if (typeof input.namespace === "string" && input.namespace !== "") found.namespaces.add(input.namespace);
  }
  let targets = null;
  try {
    // No context and no place of the harness: only what the option names itself.
    targets = optionTargets(shape, {});
  } catch {
    targets = null;
  }
  if (targets) {
    for (const namespace of targets.namespaces) found.namespaces.add(namespace);
    for (const pair of targets.pairs) {
      const at = pair.indexOf("/");
      const kind = pair.slice(0, at);
      const name = pair.slice(at + 1);
      if (TOPIC_KINDS.has(kind)) found.topics.add(name);
      else if (GROUP_KINDS.has(kind)) found.groups.add(name);
      else if (kind === "pod" && POD_ORDINAL.test(name)) addBroker(POD_ORDINAL.exec(name)[1]);
    }
    for (const name of targets.names) {
      const broker = BROKER_POD.exec(name);
      if (broker) addBroker(broker[1]);
    }
  }
  return found;
}

function sameName(a, b) {
  return String(a).toLowerCase() === String(b).toLowerCase();
}

// True when a read with these parameters is evidence for what the option names.
// A parameter the read did not carry limits nothing. One it carried admits an
// option that names nothing of that kind, or that same one, and no other.
function scopeAdmits(params, targets) {
  const given = isObject(params) ? params : {};
  if (given.topic !== undefined && [...targets.topics].some((name) => !sameName(name, given.topic))) return false;
  if (given.group_id !== undefined && [...targets.groups].some((name) => name !== given.group_id)) return false;
  if (given.subject !== undefined && [...targets.subjects].some((name) => name !== given.subject)) return false;
  if (given.broker_id !== undefined && [...targets.brokers].some((id) => id !== given.broker_id)) return false;
  return true;
}

// The collectors of a verified diagnose run that one option may be credited
// with. scopes is the collectorScopes of verifyDiagnoseEvidence, and namespace
// the one the run read. An option that names another namespace gets none. A
// collector read for one topic, broker, group or subject is left out for an
// option that names another. A read of the whole environment ({}) counts for
// every resource in it.
export function boundObservedCollectors(option, scopes, namespace) {
  const targets = optionEvidenceTargets(option);
  if (typeof namespace !== "string" || namespace === "") return [];
  if ([...targets.namespaces].some((name) => !sameName(name, namespace))) return [];
  const out = [];
  for (const scope of Array.isArray(scopes) ? scopes : []) {
    if (!isObject(scope) || typeof scope.collector !== "string" || !COLLECTOR.test(scope.collector)) continue;
    if (scopeAdmits(scope.params, targets) && !out.includes(scope.collector)) out.push(scope.collector);
  }
  return out;
}

// ---- the whole question -----------------------------------------------------------------------------------

// Checks every option and scores the lot. request is what validateAskOptions
// returns (it is checked again here, so a raw object is refused the same way).
// runtime:
//   environments        listEnvironments(config), or null when no file is configured
//   environmentName     the environment a manifest is proposed for; without it, the only configured one.
//                       It is also where observedCollectors were observed. It never stands in for the
//                       environment the write gate resolved for a command or a tool call
//   now                 the clock (a Date)
//   verifierOptions     the options of callVerifier: { baseUrl, timeoutMs, fetchImpl, readFileImpl }
//   verifyExecution     (command) => review: a test seam for verifyGatedCommand
//   observedCollectors  what the harness observed. The block cannot add to it. With an
//                       environmentName, only the options about that environment are credited with it
//   observedScopes      the collectorScopes of verifyDiagnoseEvidence, with observedNamespace, the
//                       namespace that run read. With them an option is credited only with the reads
//                       that are evidence for the namespace, topic, broker, group or subject it names
//   requiredCollectors  what the session already requires. The block can add to it, never take away
//   findings, private   passed to the scorer as they are
//   scorerOptions       what resolveOptionScorerOptions returned; { enabled: false } scores nothing
//   memoryDir           the memory folder. With it, the scorer reads for each option the decisions
//                       in force and the confirmed episodes of the one environment that option is about
//   findingKeys, resources         what the episodes are matched on, besides what the options name
//   activeDecisions, pastIncidents rows the caller already loaded. Each option is held against the
//                                  rows of its own environment
// A request with a symptom always asks plan_diagnostics for its read-only
// checks, whatever requiredCollectors it also gives, and is not scored when
// the plan does not pass.
// Returns { ok: true, question, symptom, backend, backendUsed, requiredCollectors,
// observedCollectors, options } with the options best first, or { ok: false, code, reason }.
// Never throws, and runs nothing.
export async function evaluateAskOptions(request, runtime = {}) {
  const checked = validateAskOptions(request);
  if (!checked.ok) return checked;
  const asked = checked.request;
  const settings = isObject(runtime) ? runtime : {};
  if (settings.environments !== null && settings.environments !== undefined && !Array.isArray(settings.environments)) {
    return refuse("no-environments", "The environment config could not be read.");
  }
  const scorerOptions = isObject(settings.scorerOptions) ? settings.scorerOptions : { backend: "deterministic" };
  if (scorerOptions.enabled === false) return refuse("scoring-off", 'Option scoring is turned off ("enabled": false in config/option-eval.json).');
  const verifierOptions = isObject(settings.verifierOptions) ? settings.verifierOptions : {};
  const context = {
    environments: Array.isArray(settings.environments) ? settings.environments : null,
    environmentName: typeof settings.environmentName === "string" ? settings.environmentName : "",
    now: settings.now instanceof Date ? settings.now : new Date(),
    verifierOptions,
    verify: typeof settings.verifyExecution === "function"
      ? settings.verifyExecution
      : (command) => verifyGatedCommand(command, { ...verifierOptions, gateContext: "tool-execution" }),
  };

  try {
    let required = unique([...unique(settings.requiredCollectors), ...(asked.requiredCollectors ?? [])]);
    // A symptom always asks plan_diagnostics. A list the caller gives is added
    // to the plan's checks and never stands in for them, an empty list included.
    if (asked.symptom) {
      const planned = await plannedCollectors(asked.symptom, verifierOptions);
      if (!planned.ok) return planned;
      required = unique([...required, ...planned.checks]);
    }
    const observed = unique(settings.observedCollectors);

    const checks = [];
    for (let position = 0; position < asked.options.length; position += 1) {
      const option = asked.options[position];
      const label = shownText(option.label, 80) || `Option ${position + 1}`;
      let found;
      if (option.command !== undefined) found = await checkCommand(option, label, context);
      else if (option.manifest_yaml !== undefined) found = await checkManifest(option, label, context);
      else found = checkTool(option, label, context);
      checks.push({ ...found, label, summary: option.summary === undefined ? "" : shownText(option.summary, 240) });
    }

    // Each option is scored against the memory of the environment the write gate resolved for
    // it, and of no other: the environment the caller names (environmentName, --cluster) does
    // not stand in for it. "" says the option has no single environment, so it reads no memory.
    // What was observed was observed on the environment the caller names, so an option about
    // another one, or about none, is not credited with it.
    const selected = traceEnvironment(context.environmentName);
    // With the scopes of a verified diagnose run (observedScopes, and the namespace it read),
    // an option is credited only with the reads that are evidence for what it names: none when
    // it names another namespace, and not a read of one topic, broker, group or subject when it
    // names another. Without them the credit is what it was.
    const scopes = Array.isArray(settings.observedScopes) ? settings.observedScopes : null;
    const scopeNamespace = typeof settings.observedNamespace === "string" ? settings.observedNamespace : "";
    const scoredOptions = checks.map((check, position) => {
      if (check.refused) return check.scored;
      const own = typeof check.environment === "string" ? check.environment : "";
      const placed = own && context.environments ? context.environments.find((item) => item?.name === own) : null;
      let credited = null;
      if (selected && own !== selected) credited = [];
      else if (scopes) credited = selected ? boundObservedCollectors(asked.options[position], scopes, scopeNamespace) : [];
      return {
        ...check.scored,
        environment: own,
        ...(typeof placed?.kafka === "string" && placed.kafka !== "" ? { cluster: placed.kafka } : {}),
        ...(typeof placed?.namespace === "string" && placed.namespace !== "" ? { namespace: placed.namespace } : {}),
        ...(credited ? { observedCollectors: credited } : {}),
      };
    });
    // The environment of the whole question: the one every option that was not refused is
    // about, "" when they are about more than one or one of them is about none, and the one
    // the caller named when every option was refused.
    const open = checks.filter((check) => !check.refused);
    const about = [...new Set(open.map((check) => (typeof check.environment === "string" ? check.environment : "")))];
    const environment = open.length === 0 ? selected : (about.length === 1 ? about[0] : "");
    const memoryDir = typeof settings.memoryDir === "string" && settings.memoryDir !== "" ? settings.memoryDir : "";
    const strings = (value) => (Array.isArray(value) ? unique(value) : []);
    const ranked = await scoreAskOptions(scoredOptions, {
      private: settings.private === true,
      requiredCollectors: required,
      observedCollectors: observed,
      findings: settings.findings,
      ...(asked.symptom ? { symptom: asked.symptom } : {}),
      ...(strings(settings.findingKeys).length > 0 ? { findingKeys: strings(settings.findingKeys) } : {}),
      ...(strings(settings.resources).length > 0 ? { resources: strings(settings.resources) } : {}),
      ...(Array.isArray(settings.activeDecisions) ? { activeDecisions: settings.activeDecisions } : {}),
      ...(Array.isArray(settings.pastIncidents) ? { pastIncidents: settings.pastIncidents } : {}),
    }, memoryDir ? { ...scorerOptions, memoryDir, now: context.now } : scorerOptions);

    // An option is offered only when the gate, the verifier and the scorer all let it on.
    const options = ranked.map((entry) => {
      const check = checks[entry.index];
      const blocked = check.refused || entry.score.hardBlocked === true;
      const raw = asked.options[entry.index];
      // What was checked, for the option-eval record alone, which keeps only hashes of it
      // (src/option-eval-trace.mjs). It is not enumerable: the card, the JSON and any copy
      // or dump of an entry are what they were, and none of them holds it.
      // It also names the one environment the write gate resolved for this option, "" for none:
      // a question may hold options about two environments, and each is recorded as its own.
      const option = {
        ...(raw.command !== undefined ? { command: raw.command } : {}),
        ...(raw.manifest_yaml !== undefined ? { manifest_yaml: raw.manifest_yaml } : {}),
        ...(raw.tool !== undefined ? { tool: raw.tool } : {}),
        environment: typeof check.environment === "string" ? check.environment : "",
      };
      return Object.defineProperty({
        rank: entry.rank,
        index: entry.index,
        label: check.label,
        summary: check.summary,
        kind: check.kind,
        word: check.word,
        // Room for a mixed result: two codes, two rules and the sentence that says which is which.
        reason: oneLine(check.reason, 520),
        verified: check.verified,
        viaVerifier: check.viaVerifier === true,
        blocked,
        selectable: !blocked,
        shows: blocked ? "" : oneLine(check.shows, 300),
        score: entry.score,
      }, "option", { value: option, enumerable: false });
    });
    return {
      ok: true,
      question: shownText(asked.question, 240),
      symptom: asked.symptom ?? "",
      backend: typeof scorerOptions.backend === "string" && scorerOptions.backend !== "" ? scorerOptions.backend : "deterministic",
      backendUsed: options.some((entry) => entry.score.backendUsed === true),
      environment,
      requiredCollectors: required,
      observedCollectors: observed,
      options,
    };
  } catch {
    return refuse("not-scored", "The options could not be checked.");
  }
}

// ---- output -----------------------------------------------------------------------------------------------

function gateLine(entry) {
  if (entry.blocked) return `Gate: ${entry.word}, refused. ${entry.reason}`;
  if (entry.kind === "manifest") return "Gate: allow as a proposal, with a verifier pass. Nothing is applied.";
  // Only a verifier pass is called one. Anything else names the write gate alone.
  const how = entry.verified === true ? ", with a verifier pass" : ", by the write gate's rules alone: the verifier did not check it";
  if (entry.word === "ask") return `Gate: ask${how}. It runs only when the operator approves that call.`;
  return `Gate: allow${how}.`;
}

// What checked the options, said truthfully: the verifier is named only for
// the options it answered for.
function checkedBy(options) {
  const viaVerifier = options.filter((entry) => entry?.viaVerifier === true).length;
  if (options.length > 0 && viaVerifier === options.length) return "checked by the write gate and the verifier";
  if (viaVerifier === 0) return "checked by the write gate only, none by the verifier";
  return `checked by the write gate, ${viaVerifier} of them by the verifier too`;
}

// The ranked menu: one numbered label for each option, marked on that line
// when it is refused, with its Risk and Solves lines and its gate word under
// it. An option that can be chosen also shows what it is. A refused one never does.
export function formatVerifiedAskChoices(scoredOptions) {
  const list = Array.isArray(scoredOptions) ? scoredOptions : [];
  return list.map((entry, position) => {
    const rank = Number.isInteger(entry?.rank) ? entry.rank : position + 1;
    const blocked = entry?.blocked === true || entry?.score?.hardBlocked === true;
    const label = oneLine(entry?.label ?? `Option ${position + 1}`, 80);
    const lines = [`${rank}. ${blocked ? `${BLOCKED_MARK} ` : ""}${label}`];
    for (const line of formatAskOptionScore(entry?.score).split("\n")) lines.push(`   ${line}`);
    lines.push(`   ${oneLine(gateLine({ ...entry, blocked }), 640)}`);
    if (!blocked && entry?.shows) lines.push(`   ${oneLine(entry.shows, 300)}`);
    return lines.join("\n");
  }).join("\n");
}

// What is shown for a question that was checked: one line that says what was
// done, the question, and the menu.
export function formatAskOptionsCard(result) {
  const options = Array.isArray(result?.options) ? result.options : [];
  const blocked = options.filter((entry) => entry.blocked).length;
  const head = `${NOTE_PREFIX} ${options.length} option${options.length === 1 ? "" : "s"} ${checkedBy(options)}, and scored by the harness. Nothing was run.`
    + (blocked > 0 ? ` ${blocked} ${blocked === 1 ? "is" : "are"} refused and cannot be chosen.` : "");
  const lines = [head];
  if (result?.question) lines.push(`Question: ${oneLine(result.question, 240)}`);
  lines.push(formatVerifiedAskChoices(options));
  return lines.join("\n");
}

// What is shown when the options were not scored.
export function askOptionsNotScored(reason) {
  return `${NOTE_PREFIX} Not scored. ${oneLine(reason || "The option block could not be read.", 400)}`;
}

// The same result as data, for --json. Every string is scrubbed.
export function askOptionsJson(result, { cluster = "" } = {}) {
  const text = (value) => scrubText(String(value ?? ""));
  return {
    schema_version: 1,
    cluster: text(cluster),
    question: text(result?.question),
    symptom: text(result?.symptom),
    backend: text(result?.backend),
    backend_used: result?.backendUsed === true,
    required_collectors: unique(result?.requiredCollectors).map(text),
    observed_collectors: unique(result?.observedCollectors).map(text),
    options: (Array.isArray(result?.options) ? result.options : []).map((entry) => ({
      rank: entry.rank,
      index: entry.index,
      label: text(entry.label),
      summary: text(entry.summary),
      kind: text(entry.kind),
      gate: text(entry.word),
      gate_reason: text(entry.reason),
      verified: entry.verified === true,
      verifier_checked: entry.viaVerifier === true,
      blocked: entry.blocked === true,
      selectable: entry.selectable === true,
      risk_percent: entry.score.riskPercent,
      risk_band: text(entry.score.riskBand),
      risk_driver: text(entry.score.riskDriver),
      floor_percent: entry.score.floorPercent,
      solves_percent: entry.score.solvesPercent,
      solves_band: text(entry.score.solvesBand),
      solves_driver: text(entry.score.solvesDriver),
      ceiling_percent: entry.score.ceilingPercent,
      backend_used: entry.score.backendUsed === true,
      backend_reason: entry.score.reason === null || entry.score.reason === undefined ? null : text(entry.score.reason),
    })),
  };
}
