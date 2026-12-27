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
import { verifyMcpRegistration } from "./gate-hook.mjs";
import { decideProposal } from "./gitops.mjs";
import { traceEnvironment, traceEnvironmentFor } from "./memory-traces.mjs";
import { astHasSecret, parseStrictYamlDocs } from "./option-change.mjs";
import { formatAskOptionScore, scoreAskOptions } from "./option-scorer.mjs";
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
      const registration = verifyMcpRegistration(name, {
        ...(runtime.mcpRoot !== undefined ? { root: runtime.mcpRoot } : {}),
        ...(runtime.mcpConfigFile !== undefined ? { mcpConfigFile: runtime.mcpConfigFile } : {}),
      });
      decision = enforceTool(name, runtime.environments, { now: runtime.now, arguments: input, registration });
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
// subject. An option is credited with a read only when the option itself names
// exactly that: the same namespace, and for each parameter of the read the same
// one target and no other. An option that names no topic is not credited with a
// read of one topic. Names are compared as they are written, with no change of
// case. Everything below reads the option and nothing a caller says about it,
// and when what an option names cannot be read with certainty it is credited
// with nothing.

const PLAIN_KIND = /^[A-Za-z][A-Za-z0-9]{0,62}$/;
const BROKER_ID = /^(?:0|[1-9][0-9]{0,3})$/;
const CLUSTER_KEY = "strimzi.io/cluster";
const BROKER_ROLE_KEY = "strimzi.io/broker-role";
const POD_INDEX_KEY = "apps.kubernetes.io/pod-index";
const TOOL_SCOPE_KEYS = Object.freeze({
  topics: ["topic", "topicName", "topic_name"],
  groups: ["group", "groupId", "group_id"],
  subjects: ["subject"],
  brokers: ["broker", "brokerId", "broker_id"],
});

// What one part of an option names. namespace is null when it names none.
function newUnit(namespace = null) {
  return { namespace, topics: new Set(), groups: new Set(), subjects: new Set(), brokers: new Set() };
}

function nonEmpty(value) {
  return typeof value === "string" && value !== "";
}

// The broker id a Pod name stands for, or null. Only a Pod of this Kafka
// cluster counts: <cluster>-broker-<n> or <cluster>-kafka-<n>, the whole name.
// A number at the end of any other name (redis-0, other-broker-0) says nothing.
function brokerOfPodName(name, kafka) {
  if (!nonEmpty(name) || !nonEmpty(kafka)) return null;
  for (const role of ["broker", "kafka"]) {
    const prefix = `${kafka}-${role}-`;
    if (name.startsWith(prefix) && BROKER_ID.test(name.slice(prefix.length))) return Number(name.slice(prefix.length));
  }
  return null;
}

// One unit for each document of a manifest, or null. The whole text is parsed
// (src/option-change.mjs), every document of it, and nothing is read with a
// pattern. null when the text is not YAML the parser reads, holds a Secret, has
// a document without a plain kind and a metadata.name, carries a
// strimzi.io/cluster that is not this environment's Kafka cluster, or has a
// spec, labels, annotations or Kafka Connect config that is not a mapping.
function manifestUnits(text, placed) {
  const docs = parseStrictYamlDocs(text, { requireScrubbed: false });
  if (docs === null || docs.length === 0 || astHasSecret(docs)) return null;
  const kafka = nonEmpty(placed?.kafka) ? placed.kafka : "";
  const units = [];
  for (const doc of docs) {
    if (!(doc instanceof Map)) return null;
    const kind = doc.get("kind");
    const metadata = doc.get("metadata");
    if (typeof kind !== "string" || !PLAIN_KIND.test(kind) || !(metadata instanceof Map)) return null;
    const name = metadata.get("name");
    if (!nonEmpty(name)) return null;
    let namespace = null;
    if (metadata.has("namespace")) {
      namespace = metadata.get("namespace");
      if (!nonEmpty(namespace)) return null;
    }
    // A field that is not there is read as empty. One that is there and is not a
    // mapping (a text, a list, nothing after the colon) is a manifest this reader
    // does not understand, and it is not read as if the field were missing.
    const mapping = (holder, key) => {
      if (!holder.has(key)) return new Map();
      return holder.get(key) instanceof Map ? holder.get(key) : null;
    };
    const labels = mapping(metadata, "labels");
    const annotations = mapping(metadata, "annotations");
    const spec = mapping(doc, "spec");
    if (labels === null || annotations === null || spec === null) return null;
    for (const holder of [labels, annotations]) {
      if (!holder.has(CLUSTER_KEY)) continue;
      const cluster = holder.get(CLUSTER_KEY);
      if (!nonEmpty(cluster) || cluster !== kafka) return null;
    }
    const unit = newUnit(namespace);
    // The field that names the thing wins over the name of the resource, and is never mixed with it.
    const named = (holder, key) => {
      if (!holder.has(key)) return name;
      return nonEmpty(holder.get(key)) ? holder.get(key) : null;
    };
    if (kind === "KafkaTopic") {
      const topic = named(spec, "topicName");
      if (topic === null) return null;
      unit.topics.add(topic);
    } else if (kind === "KafkaConsumerGroup") {
      const group = named(spec, "groupId");
      if (group === null) return null;
      unit.groups.add(group);
    } else if (kind === "KafkaConnect") {
      const config = mapping(spec, "config");
      if (config === null) return null;
      if (config.has("group.id")) {
        if (!nonEmpty(config.get("group.id"))) return null;
        unit.groups.add(config.get("group.id"));
      }
    } else if (kind === "Pod") {
      // The name says which broker only in the two canonical forms. For any other
      // name the labels have to say it in full: this cluster, a broker, and its
      // index. The number a name ends in is never taken for the index.
      const byName = brokerOfPodName(name, kafka);
      const ofCluster = kafka !== "" && labels.get(CLUSTER_KEY) === kafka;
      // A Pod that says it is not a broker (a controller named <kafka>-kafka-0),
      // or says so in a way this reader does not know: not read.
      if (labels.has(BROKER_ROLE_KEY) && labels.get(BROKER_ROLE_KEY) !== "true") return null;
      let byLabel = null;
      if (labels.has(POD_INDEX_KEY)) {
        const index = labels.get(POD_INDEX_KEY);
        if (typeof index !== "string" || !BROKER_ID.test(index)) return null;
        // A canonical name and an index that disagree name no one broker.
        if (byName !== null && byName !== Number(index)) return null;
        if (ofCluster && labels.get(BROKER_ROLE_KEY) === "true") byLabel = Number(index);
      }
      const id = byName ?? byLabel;
      if (id !== null) unit.brokers.add(id);
    }
    units.push(unit);
  }
  return units;
}

// True when a word of the line is nothing but quotes with nothing in them
// ("", '', ""''), or a quote is left open. The tokenizer of the write gate
// drops such a word, and every word after it then stands one place to the left:
// in exec -a "" -c the -c would be read as the label, and in
// --user "" --kubeconfig=/tmp/other.yaml the kubeconfig as the user. Quotes
// inside a quoted word ('foo "" bar') are that word's own text, and a word with
// anything beside its empty quotes (--foo="") is kept by the tokenizer.
function hasEmptyQuotedWord(command) {
  let quote = null;
  let hasChars = false;
  let sawQuote = false;
  for (const c of String(command)) {
    if (quote) {
      if (c === quote) quote = null;
      else hasChars = true;
      continue;
    }
    if (c === '"' || c === "'") {
      quote = c;
      sawQuote = true;
      continue;
    }
    if (c === " " || c === "\t") {
      if (sawQuote && !hasChars) return true;
      hasChars = false;
      sawQuote = false;
      continue;
    }
    hasChars = true;
  }
  return quote !== null || (sawQuote && !hasChars);
}

// True when a command line is plain words: every quote is closed, no word is
// an empty pair of quotes, and nothing in it is left for a shell to expand,
// chain or redirect.
function plainCommandLine(command) {
  if (typeof command !== "string" || hasEmptyQuotedWord(command)) return false;
  let quote = null;
  for (const c of command) {
    if (quote) {
      if (c === quote) quote = null;
      else if (quote === '"' && (c === "$" || c === "`" || c === "\\")) return false;
      continue;
    }
    if (c === '"' || c === "'") quote = c;
    else if ("$`*?[]{}~<>|&;()!\\#\n\r".includes(c)) return false;
  }
  return quote === null;
}

// The flags of kubectl and oc this reader knows the shape of. A flag that is in
// neither list may or may not take the next word, so the command is not read.
const KUBE_VALUE_FLAGS = new Set([
  "-n", "--namespace", "--context", "--user", "-o", "--output", "--replicas", "--timeout",
  "--grace-period", "-c", "--container", "--request-timeout", "--tail", "--since", "--since-time", "--type", "--patch", "--sort-by",
  "--chunk-size", "--current-replicas", "--resource-version", "--to-revision", "--revision", "--pod-running-timeout", "--field-manager",
  "--subresource", "--template", "--limit-bytes", "--max-log-requests", "--for",
]);
const KUBE_BARE_FLAGS = new Set([
  "--force", "--all", "-w", "--watch", "--watch-only", "--wait", "--now", "--overwrite", "--ignore-not-found", "--show-labels",
  "--no-headers", "-i", "-t", "-it", "-ti", "--stdin", "--tty", "--previous", "--show-kind", "--show-managed-fields", "--all-containers",
  "--timestamps", "--follow", "--prefix", "--local", "--list", "--quiet", "-q", "--containers", "--dry-run", "--cascade",
  "--ignore-errors", "--insecure-skip-tls-verify-backend",
  "--ignore-daemonsets", "--delete-emptydir-data", "--disable-eviction",
]);
// These read targets from somewhere else, reach every namespace, or point the command at another cluster.
const KUBE_REFUSED_FLAGS = new Set([
  "-A", "--all-namespaces", "--filename", "-k", "--kustomize", "--raw", "-R", "--recursive", "--all",
  "--cluster", "--server", "-s", "--kubeconfig", "--as", "--as-group", "--token",
]);
const KUBE_SELECTOR_FLAGS = new Set(["-l", "--selector", "--field-selector"]);
const KUBE_SHORT_VALUE = new Set(["-n", "-o", "-c"]);
const KUBE_SHORT_REFUSED = new Set(["-f", "-k", "-s"]);
const KUBE_ONCE = new Set(["-n", "--namespace", "--context"]);
const KUBE_GENERIC_VERBS = new Set(["get", "describe", "delete", "patch", "edit", "scale", "wait"]);
// The verbs whose first word after the verb is a Pod, with or without `pod/` in front.
const KUBE_POD_VERBS = new Set(["logs", "exec", "attach", "port-forward"]);
const KUBE_ROLLOUT = new Set(["restart", "status", "undo", "pause", "resume", "history"]);
const TOPIC_TYPES = new Set(["kafkatopic", "kafkatopics", "kt"]);
const GROUP_TYPES = new Set(["kafkaconsumergroup", "kafkaconsumergroups"]);
const POD_TYPES = new Set(["pod", "pods", "po"]);
const RESOURCE_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$/;

// What a selector says about where a command reads, and nothing else. A selector
// picks resources by a label or a field and never names one, so no topic,
// broker, group or subject is read out of it. It can still contradict the
// environment: a strimzi.io/cluster that is not this Kafka cluster, or a
// metadata.namespace. Returns null for a selector that cannot be read or that
// asks for another cluster, and otherwise { namespace }, the namespace a field
// selector holds the command to ("" for none).
function readSelector(field, value, kafka) {
  if (!nonEmpty(value)) return null;
  const terms = [];
  let depth = 0;
  let term = "";
  for (const c of value) {
    if (c === "(") depth += 1;
    else if (c === ")") depth -= 1;
    if (depth < 0) return null;
    if (c === "," && depth === 0) {
      terms.push(term);
      term = "";
    } else {
      term += c;
    }
  }
  terms.push(term);
  if (depth !== 0) return null;
  const watched = field ? "metadata.namespace" : CLUSTER_KEY;
  let namespace = "";
  for (const raw of terms) {
    const parts = /^!?([A-Za-z0-9._/-]+)(.*)$/s.exec(raw.trim());
    if (parts === null) return null;
    if (parts[1] !== watched) continue;
    // Only `key=value` and `key==value` say which one. Any other test on this key is not read.
    const equal = /^\s*==?\s*([A-Za-z0-9._-]+)\s*$/.exec(raw.trim().startsWith("!") ? "" : parts[2]);
    if (equal === null) return null;
    if (field) {
      if (namespace !== "" && namespace !== equal[1]) return null;
      namespace = equal[1];
    } else if (equal[1] !== kafka) {
      return null;
    }
  }
  return { namespace };
}

// What one kubectl or oc command names, or null when it cannot be read with certainty.
function kubeUnit(tokens, placed) {
  const kafka = nonEmpty(placed?.kafka) ? placed.kafka : "";
  const positionals = [];
  const seen = new Map();
  let selected = false;
  let pinned = "";
  for (let i = 1; i < tokens.length; i += 1) {
    const token = String(tokens[i]);
    if (token === "--") {
      // After `--` comes the command of exec, which names nothing here. For any other verb the
      // words after it are more names, and a reader may not see them as such.
      if (positionals[0] !== "exec") return null;
      break;
    }
    if (!token.startsWith("-") || token === "-") {
      positionals.push(token);
      continue;
    }
    const eq = token.indexOf("=");
    let name = eq === -1 ? token : token.slice(0, eq);
    let value = eq === -1 ? null : token.slice(eq + 1);
    // -nkafka and -ojson: a short flag with its value attached.
    if (!token.startsWith("--") && token.length > 2 && !KUBE_BARE_FLAGS.has(token)) {
      if (KUBE_SHORT_REFUSED.has(token.slice(0, 2))) return null;
      if (token.startsWith("-l")) {
        name = "-l";
        value = token.slice(token[2] === "=" ? 3 : 2);
      } else if (eq === -1 && KUBE_SHORT_VALUE.has(token.slice(0, 2))) {
        name = token.slice(0, 2);
        value = token.slice(2);
      }
    }
    if (KUBE_REFUSED_FLAGS.has(name)) return null;
    if (KUBE_SELECTOR_FLAGS.has(name)) {
      if (value === null) {
        i += 1;
        if (i >= tokens.length) return null;
        value = String(tokens[i]);
      }
      const read = readSelector(name === "--field-selector", value, kafka);
      if (read === null) return null;
      if (read.namespace !== "") {
        if (pinned !== "" && pinned !== read.namespace) return null;
        pinned = read.namespace;
      }
      selected = true;
      continue;
    }
    // -f and -p mean follow and previous for logs. Elsewhere -f is a file, which is not read, and
    // -p is the patch of `patch`, which takes the next word.
    if ((name === "-f" || name === "-p") && value === null) {
      if (positionals[0] === "logs") continue;
      if (name !== "-p" || positionals[0] !== "patch") return null;
      i += 1;
      if (i >= tokens.length) return null;
      continue;
    }
    if (KUBE_VALUE_FLAGS.has(name)) {
      if (value === null) {
        i += 1;
        if (i >= tokens.length) return null;
        value = String(tokens[i]);
      }
      if (KUBE_ONCE.has(name)) {
        const key = name === "-n" ? "--namespace" : name;
        // Named twice, the last one wins on the cluster and the first one is what a reader sees.
        if (seen.has(key)) return null;
        seen.set(key, value);
      }
    } else if (!KUBE_BARE_FLAGS.has(name)) {
      return null;
    }
  }
  let namespace = null;
  if (seen.has("--namespace")) {
    namespace = seen.get("--namespace");
    if (!nonEmpty(namespace)) return null;
  }
  // A field selector on metadata.namespace holds the command to that namespace as -n does.
  if (pinned !== "") {
    if (namespace !== null && namespace !== pinned) return null;
    namespace = pinned;
  }
  const unit = newUnit(namespace);
  const verb = positionals[0];
  const rest = positionals.slice(1);
  const pairs = [];
  const typed = (words) => {
    // Either `kind/name` words, or one kind and then names. A mix, or a list of kinds, is not read.
    if (words.length === 0) return true;
    if (words.every((word) => word.includes("/"))) {
      for (const word of words) {
        const at = word.indexOf("/");
        pairs.push([word.slice(0, at), word.slice(at + 1)]);
      }
      return true;
    }
    if (words.some((word) => word.includes("/")) || words[0].includes(",")) return false;
    for (const name of words.slice(1)) pairs.push([words[0], name]);
    return true;
  };
  if (KUBE_GENERIC_VERBS.has(verb)) {
    if (!typed(rest)) return null;
  } else if (verb === "rollout") {
    if (!KUBE_ROLLOUT.has(rest[0]) || !typed(rest.slice(1))) return null;
  } else if (verb === "annotate" || verb === "label") {
    // After the resource come key=value and key- words. A key may hold a slash, and is not a resource.
    const end = rest.findIndex((word) => word.includes("=") || word.endsWith("-"));
    if (!typed(end === -1 ? rest : rest.slice(0, end))) return null;
  } else if (KUBE_POD_VERBS.has(verb)) {
    // The Pod is the first word after the verb. What follows it is a container or a port.
    // With a selector and no Pod, the command names none.
    if (rest.length === 0 && !selected) return null;
    if (rest.length > 0 && !typed(rest[0].includes("/") ? [rest[0]] : ["pod", rest[0]])) return null;
  } else if (verb === "top") {
    if (rest[0] !== "pod" && rest[0] !== "pods" && rest[0] !== "node" && rest[0] !== "nodes") return null;
    if (!typed(rest)) return null;
  } else if (verb === "cordon" || verb === "uncordon" || verb === "drain") {
    if (!typed(["node", ...rest])) return null;
  } else {
    return null;
  }
  for (const [rawType, name] of pairs) {
    if (!RESOURCE_NAME.test(name)) return null;
    // A kind is written in any case, and may carry its API group: kafkatopics.kafka.strimzi.io.
    const type = rawType.toLowerCase().split(".")[0];
    if (TOPIC_TYPES.has(type)) unit.topics.add(name);
    else if (GROUP_TYPES.has(type)) unit.groups.add(name);
    else if (POD_TYPES.has(type)) {
      const id = brokerOfPodName(name, kafka);
      if (id !== null) unit.brokers.add(id);
    }
  }
  return unit;
}

const KAFKA_TARGET_FLAGS = Object.freeze({ "--topic": "topics", "--group": "groups", "--subject": "subjects", "--broker": "brokers", "--broker-id": "brokers" });
// These name several targets, or keep them in a file.
const KAFKA_REFUSED_FLAGS = new Set([
  "--broker-list", "--whitelist", "--include", "--exclude", "--all-topics", "--all-groups", "--topics-to-move-json-file",
  "--reassignment-json-file", "--offset-json-file", "--path-to-json-file", "--from-file", "--entity-default", "--exclude-internal",
]);
const KAFKA_ENTITY_KINDS = Object.freeze({ topics: "topics", brokers: "brokers", groups: "groups" });

// What one Kafka tool command names, or null. A target named twice is not read.
function kafkaUnit(tokens) {
  const unit = newUnit();
  const once = new Map();
  for (let i = 1; i < tokens.length; i += 1) {
    const token = String(tokens[i]);
    const eq = token.indexOf("=");
    const name = eq === -1 || !token.startsWith("--") ? token : token.slice(0, eq);
    if (KAFKA_REFUSED_FLAGS.has(name)) return null;
    if (!Object.hasOwn(KAFKA_TARGET_FLAGS, name) && name !== "--entity-type" && name !== "--entity-name") continue;
    let value = eq === -1 || !token.startsWith("--") ? null : token.slice(eq + 1);
    if (value === null) {
      i += 1;
      if (i >= tokens.length || String(tokens[i]).startsWith("--")) return null;
      value = String(tokens[i]);
    }
    const key = Object.hasOwn(KAFKA_TARGET_FLAGS, name) ? KAFKA_TARGET_FLAGS[name] : name;
    if (value === "" || once.has(key)) return null;
    once.set(key, value);
  }
  const entityType = once.get("--entity-type");
  const entityName = once.get("--entity-name");
  if (entityName !== undefined) {
    if (entityType === undefined) return null;
    const kind = Object.hasOwn(KAFKA_ENTITY_KINDS, entityType) ? KAFKA_ENTITY_KINDS[entityType] : "";
    if (kind !== "") {
      if (once.has(kind)) return null;
      once.set(kind, entityName);
    }
  }
  for (const kind of ["topics", "groups", "subjects"]) if (once.has(kind)) unit[kind].add(once.get(kind));
  if (once.has("brokers")) {
    if (!BROKER_ID.test(once.get("brokers"))) return null;
    unit.brokers.add(Number(once.get("brokers")));
  }
  return unit;
}

// The name of the program a word runs, or "" for a word that is empty or holds
// whitespace: 'ssh bastion /usr/bin/kubectl' is one quoted word that ends in
// kubectl, and it is not kubectl.
const programOf = (word) => {
  const text = String(word);
  if (text === "" || /\s/.test(text)) return "";
  return text.split(/[/\\]/).pop().toLowerCase().replace(/\.(?:sh|bat|exe)$/, "");
};
// The wrappers the write gate (src/policy.mjs) reads as running the command
// somewhere else or with words of their own: as another user or root, on
// another host, in another root folder, or once for each line of some input.
const ELSEWHERE = new Set([
  "sudo", "doas", "su", "runuser", "pkexec", "run0", "setpriv", "sg", "chroot",
  "ssh", "autossh", "mosh",
  "xargs", "gxargs", "parallel", "sem", "find", "gfind",
]);
const MOVES_KUBECONFIG = /(?:^|[^A-Za-z0-9_])(?:KUBECONFIG|HOME)(?:$|[^A-Za-z0-9_])/;
const isAssignmentWord = (word) => /^[A-Za-z_][A-Za-z0-9_]*=/.test(word);
const isToolProgram = (program) => program === "kubectl" || program === "oc" || program === "helm" || program.startsWith("kafka-");
// How many wrappers may stand in front of one command before it is not read. The write gate reads
// as many (resolveItems in src/policy.mjs stops past depth 5).
const MAX_WRAPPERS = 6;
const STOP = -1;

// Reads the flags of one wrapper from words[from] on, and returns the index of
// the first word that is not one of them (a "--" is read and ends them), or
// STOP for a flag that is not in the wrapper's list. known is:
//   letters  the short flags that take no value, alone or bundled (-sn)
//   bare     the long flags that take no value, each written in full
//   value    the flags that take a value, short and long. The value is the next
//            word, or is attached: -w2, --wait=2
// A long flag cut short, a lone "-", and a letter that is in neither list stop the reading.
function ownFlags(words, from, known) {
  const letters = known.letters ?? "";
  const bare = known.bare ?? [];
  const value = known.value ?? [];
  let i = from;
  while (i < words.length) {
    const token = words[i];
    if (token === "--") return i + 1;
    if (!token.startsWith("-")) return i;
    if (token === "-") return STOP;
    if (token.startsWith("--")) {
      const equals = token.indexOf("=");
      if (equals === -1) {
        if (bare.includes(token)) i += 1;
        else if (value.includes(token) && i + 1 < words.length) i += 2;
        else return STOP;
      } else if (bare.includes(token) || (value.includes(token.slice(0, equals)) && equals < token.length - 1)) {
        i += 1;
      } else {
        return STOP;
      }
      continue;
    }
    for (let j = 1; j < token.length; j += 1) {
      if (letters.includes(token[j])) continue;
      if (!value.includes(`-${token[j]}`)) return STOP;
      // The value is the rest of this word, or the next word.
      if (j === token.length - 1) {
        if (i + 1 >= words.length) return STOP;
        i += 1;
      }
      break;
    }
    i += 1;
  }
  return i;
}

// A wrapper that takes only flags of its own in front of the command.
const flagsOnly = (known) => (words, from) => ownFlags(words, from, known);
// A wrapper that takes its flags and then one word of its own (a duration, a priority) that has to look like one.
const flagsThenWord = (known, shape) => (words, from) => {
  const at = ownFlags(words, from, known);
  if (at === STOP) return STOP;
  return shape.test(words[at] ?? "") ? at + 1 : STOP;
};
// -h, -V, --help and --version are not here: with one of them flock prints a
// text and runs no command.
const FLOCK_FLAGS = Object.freeze({
  letters: "sxunoFe",
  bare: ["--shared", "--exclusive", "--unlock", "--nb", "--nonblock", "--close", "--no-fork"],
  value: ["-w", "--wait", "--timeout", "-E", "--conflict-exit-code"],
});
// -x and --exec, which run the words as they are, and -g are not here.
const WATCH_FLAGS = Object.freeze({
  letters: "dtpcbe",
  bare: ["--differences", "--differences=cumulative", "--no-title", "--precise", "--color", "--beep", "--errexit"],
  value: ["-n", "--interval"],
});
// A word a shell would split or read as more than the word itself: an empty
// word, or one with whitespace, a quote, or a character the shell acts on.
const SHELL_READS = /[\s"'$`*?[\]{}~<>|&;()!\\#]/;

// The words of a wrapper that only takes "--" before its command.
function bareWrapper(words, from) {
  if (words[from] === "--") return from + 1;
  return from < words.length && words[from].startsWith("-") ? STOP : from;
}

// The local wrappers this reader knows. Each takes the words and the index
// after the wrapper's own name, reads the wrapper's flags and their operands,
// and returns the index of the word it runs, or STOP when it clears or changes
// what KUBECONFIG and HOME say, or has a flag this reader does not know.
const LOCAL_WRAPPERS = {
  // bash's exec: -l is a login shell, -a LABEL (or -aLABEL) only names argv[0],
  // and -c, alone or in a bundle, starts the command with an empty environment.
  exec(words, from) {
    let i = from;
    while (i < words.length) {
      const token = words[i];
      if (token === "--") return i + 1;
      if (!token.startsWith("-") || token === "-") break;
      if (token.startsWith("--")) return STOP;
      for (let j = 1; j < token.length; j += 1) {
        const letter = token[j];
        if (letter === "l") continue;
        if (letter !== "a") return STOP;
        // The label is the rest of this word, or the next word. It is a name and is not read as a program.
        if (j === token.length - 1) {
          if (i + 1 >= words.length) return STOP;
          i += 1;
        }
        break;
      }
      i += 1;
    }
    return i;
  },
  // env takes only what is listed here: NAME=VALUE, --, -v, -C DIR (or -CDIR),
  // --chdir DIR and --chdir=DIR. Everything else is not read: -, -i and -u, which
  // change the environment, -S and --split-string, whose value is a command line
  // of its own (env -S 'ssh bastion' kubectl ...), a long flag cut short as GNU
  // getopt allows (--split=, --uns=, --ign=), and any flag not known here.
  env(words, from) {
    let i = from;
    while (i < words.length) {
      const token = words[i];
      if (token === "--") return i + 1;
      if (isAssignmentWord(token)) {
        if (MOVES_KUBECONFIG.test(token)) return STOP;
        i += 1;
        continue;
      }
      if (!token.startsWith("-")) break;
      if (token === "--chdir") {
        // The folder is a name, but one that spells KUBECONFIG= or HOME= is not taken on trust.
        if (i + 1 >= words.length || MOVES_KUBECONFIG.test(words[i + 1])) return STOP;
        i += 2;
        continue;
      }
      if (token.startsWith("--")) {
        if (!/^--chdir=./.test(token) || MOVES_KUBECONFIG.test(token)) return STOP;
        i += 1;
        continue;
      }
      if (token === "-") return STOP;
      for (let j = 1; j < token.length; j += 1) {
        const letter = token[j];
        if (letter === "v") continue;
        if (letter !== "C") return STOP;
        // The folder is the rest of this word, or the next word.
        let folder = token.slice(j + 1);
        if (folder === "") {
          if (i + 1 >= words.length) return STOP;
          i += 1;
          folder = words[i];
        }
        if (MOVES_KUBECONFIG.test(folder)) return STOP;
        break;
      }
      i += 1;
    }
    return i;
  },
  nice(words, from) {
    let i = from;
    while (i < words.length) {
      const token = words[i];
      if (token === "--") return i + 1;
      if (!token.startsWith("-")) break;
      if (token === "-n" || token === "--adjustment") {
        if (!/^[+-]?\d+$/.test(words[i + 1] ?? "")) return STOP;
        i += 2;
      } else if (/^-(?:n[+-]?)?\d+$/.test(token) || /^--adjustment=[+-]?\d+$/.test(token)) {
        i += 1;
      } else {
        return STOP;
      }
    }
    return i;
  },
  // The duration is not optional.
  timeout: flagsThenWord({ letters: "v", bare: ["--preserve-status", "--foreground", "--verbose"], value: ["-s", "--signal", "-k", "--kill-after"] }, /^\d+(?:\.\d+)?[smhd]?$/),
  // -p, -P and -u are about a process that is already running, and are not in the list.
  ionice: flagsOnly({ letters: "t", bare: ["--ignore"], value: ["-c", "--class", "-n", "--classdata"] }),
  taskset(words, from) {
    const token = words[from] ?? "";
    if (token === "-c" || token === "--cpu-list") return /^\d+(?:[-,:]\d+)*$/.test(words[from + 1] ?? "") ? from + 2 : STOP;
    return /^(?:0x)?[0-9a-fA-F]+$/.test(token) ? from + 1 : STOP;
  },
  // A policy and then the priority. -p is about a process that is already running.
  chrt: flagsThenWord({ letters: "bforiR", bare: ["--batch", "--fifo", "--other", "--rr", "--idle", "--reset-on-fork"] }, /^\d+$/),
  time: flagsOnly({ letters: "p", bare: ["--portability"] }),
  // watch joins the words after its flags with spaces and gives the text to
  // sh -c. A word that holds a space is then more than one word, and
  // 'ssh bastion /usr/bin/kubectl' runs ssh. So every word after the flags, to
  // the end of the line, has to be one the shell leaves as it is. An empty
  // word ("") never comes this far: the walker stops at it on any line.
  watch(words, from) {
    const at = ownFlags(words, from, WATCH_FLAGS);
    if (at === STOP || at >= words.length) return STOP;
    return words.slice(at).some((word) => word === "" || SHELL_READS.test(word)) ? STOP : at;
  },
  stdbuf: flagsOnly({ value: ["-i", "--input", "-o", "--output", "-e", "--error"] }),
  setsid: flagsOnly({ letters: "wfc", bare: ["--wait", "--fork", "--ctty"] }),
  caffeinate: flagsOnly({ letters: "dimsu", value: ["-w", "-t"] }),
  // flock [flags] FILE [flags] command. The lock file (or the number of an open
  // file) is one word of flock's own, whatever it is called: /tmp/kubectl is a
  // file here, and the command is what comes after it. -c and --command take the
  // command as one text, and are not in the list.
  flock(words, from) {
    let at = ownFlags(words, from, FLOCK_FLAGS);
    if (at === STOP || at >= words.length || words[at].startsWith("-") || MOVES_KUBECONFIG.test(words[at])) return STOP;
    at = ownFlags(words, at + 1, FLOCK_FLAGS);
    return at === STOP || at >= words.length ? STOP : at;
  },
  nohup: bareWrapper,
  // command -p changes the PATH, and -v and -V run nothing.
  command: bareWrapper,
};
LOCAL_WRAPPERS.genv = LOCAL_WRAPPERS.env;
Object.freeze(LOCAL_WRAPPERS);

// True when what stands in front of the command may point it at another
// cluster, or cannot be read. The line is walked from the left, one wrapper at
// a time, and every flag and operand of a wrapper is read as that wrapper's own,
// so the label of exec -a is never taken for a program and a flag after it is
// never missed. It may point elsewhere when a word sets KUBECONFIG or HOME,
// env unsets a variable or empties the environment (-u, --unset, -i, -), as
// exec -c does, sudo, run0 or another change of user changes the home folder
// and with it the default kubeconfig, ssh runs it on another host, or xargs,
// parallel or find run it with words of their own. A wrapper this reader does
// not know, a flag of a wrapper it does not know, and a line with no kubectl,
// oc, helm or Kafka tool at the end of its wrappers are not read either.
export function wrapperMovesKubeconfig(command) {
  // An empty quoted word would be dropped below, and the words after it read one place to the left.
  if (typeof command !== "string" || hasEmptyQuotedWord(command)) return true;
  let words = [];
  try {
    words = tokenize(command).map(String);
  } catch {
    return true;
  }
  let i = 0;
  // What a shell sets for the one command: NAME=VALUE words in front of it.
  while (i < words.length && isAssignmentWord(words[i])) {
    if (MOVES_KUBECONFIG.test(words[i])) return true;
    i += 1;
  }
  for (let depth = 0; depth <= MAX_WRAPPERS && i < words.length; depth += 1) {
    // A program or wrapper word with whitespace in it is not a name, whatever it ends in.
    if (/\s/.test(words[i])) return true;
    const program = programOf(words[i]);
    if (isToolProgram(program)) return false;
    // A local wrapper is known by its own name alone, in any folder: nice.sh and env.exe are other programs.
    const local = words[i].split(/[/\\]/).pop();
    if (ELSEWHERE.has(program) || !Object.hasOwn(LOCAL_WRAPPERS, local)) return true;
    i = LOCAL_WRAPPERS[local](words, i + 1);
    if (i === STOP) return true;
  }
  return true;
}

// One unit for each kubectl, oc or Kafka tool command a command line runs, or
// null: a line a shell would expand or chain, one the write gate does not
// cover, a helm command, a command behind a wrapper that may move it to another
// kubeconfig, or a command whose flags cannot be read with certainty.
function commandUnits(command, placed) {
  if (!plainCommandLine(command) || wrapperMovesKubeconfig(command)) return null;
  let commands = [];
  try {
    commands = gatedCommands(command);
  } catch {
    return null;
  }
  if (!Array.isArray(commands) || commands.length === 0) return null;
  const units = [];
  for (const tokens of commands) {
    if (!Array.isArray(tokens) || tokens.length === 0 || /\s/.test(String(tokens[0]))) return null;
    const program = programOf(tokens[0]);
    let unit = null;
    if (program === "kubectl" || program === "oc") unit = kubeUnit(tokens, placed);
    else if (program.startsWith("kafka-")) unit = kafkaUnit(tokens);
    if (unit === null) return null;
    units.push(unit);
  }
  return units;
}

// The unit of a tool call, or null. Two keys that name the same kind of target
// (topic and topicName) with different values are not read.
function toolUnits(tool) {
  if (!isObject(tool)) return null;
  const input = tool.arguments === undefined ? {} : tool.arguments;
  if (!isObject(input)) return null;
  const unit = newUnit();
  if (Object.hasOwn(input, "namespace")) {
    if (!nonEmpty(input.namespace)) return null;
    unit.namespace = input.namespace;
  }
  for (const [kind, keys] of Object.entries(TOOL_SCOPE_KEYS)) {
    const values = new Set();
    for (const key of keys) {
      if (!Object.hasOwn(input, key)) continue;
      const value = input[key];
      if (kind === "brokers") {
        const text = Number.isInteger(value) ? String(value) : value;
        if (typeof text !== "string" || !BROKER_ID.test(text)) return null;
        values.add(Number(text));
      } else {
        if (!nonEmpty(value)) return null;
        values.add(value);
      }
    }
    if (values.size > 1) return null;
    for (const value of values) unit[kind].add(value);
  }
  return [unit];
}

// The environment a tool call is in, or null. Only the call's own arguments
// say it, each compared as written: cluster is the name of the selected
// environment, namespace is that environment's namespace, and kafka, when the
// call gives one, is the Kafka cluster configured for it. A call that leaves
// cluster or namespace out, or gives another value for any of the three, is in
// no environment, and so is a call with a kafka where none is configured.
function toolEnvironment(option, selected, environments) {
  const input = isObject(option) && isObject(option.tool) ? option.tool.arguments : null;
  if (!isObject(input) || !nonEmpty(selected) || !Array.isArray(environments)) return null;
  const found = environments.filter((item) => item?.name === selected);
  if (found.length !== 1 || !nonEmpty(found[0].namespace)) return null;
  if (!Object.hasOwn(input, "cluster") || input.cluster !== selected) return null;
  if (!Object.hasOwn(input, "namespace") || input.namespace !== found[0].namespace) return null;
  if (Object.hasOwn(input, "kafka") && (!nonEmpty(found[0].kafka) || input.kafka !== found[0].kafka)) return null;
  return found[0];
}

// What one option names: a unit for each document of its manifest, for each
// command its command line runs, or for its tool call. Each unit is
// { namespace, topics, groups, subjects, brokers }, with namespace null when
// that part names none and each set holding the names as they were written.
// null says the option could not be read with certainty, which is not the same
// as naming nothing. placed is the environment the write gate resolved for the
// option ({ kafka, namespace }): only a Pod of its Kafka cluster is a broker.
export function optionEvidenceUnits(option, placed = null) {
  const raw = isObject(option) ? option : {};
  try {
    if (typeof raw.command === "string") return commandUnits(raw.command, placed);
    if (typeof raw.manifest_yaml === "string") return manifestUnits(raw.manifest_yaml, placed);
    if (raw.tool !== undefined) return toolUnits(raw.tool);
  } catch {
    return null;
  }
  return null;
}

function exactly(set, value) {
  return set.size === 1 && set.has(value);
}

// True when a read with these parameters is evidence for what the unit names:
// for every parameter the read carried, the unit names that one target and no
// other. A unit that names no topic is not evidence-bound to a read of a topic.
function scopeAdmits(params, unit) {
  if (params === undefined || params === null) return true;
  if (!isObject(params)) return false;
  for (const [key, value] of Object.entries(params)) {
    if (key === "topic") {
      if (!nonEmpty(value) || !exactly(unit.topics, value)) return false;
    } else if (key === "group_id") {
      if (!nonEmpty(value) || !exactly(unit.groups, value)) return false;
    } else if (key === "subject") {
      if (!nonEmpty(value) || !exactly(unit.subjects, value)) return false;
    } else if (key === "broker_id") {
      const text = Number.isInteger(value) ? String(value) : value;
      if (typeof text !== "string" || !BROKER_ID.test(text) || !exactly(unit.brokers, Number(text))) return false;
    } else {
      return false;
    }
  }
  return true;
}

// The collectors of a verified diagnose run that one option is credited with.
// scopes is the collectorScopes of verifyDiagnoseEvidence, which has already
// held each collector to the pinned mapping and worked its read out again, and
// namespace is the one the run read. placed is the environment the write gate
// resolved for the option. Every part of the option has to be in that
// namespace (a part that names none is in the environment's own), and has to
// match every parameter of a read exactly. A read with no parameters is of the
// whole environment and counts for every option in its namespace. An option
// that cannot be read with certainty is credited with nothing.
export function boundObservedCollectors(option, scopes, namespace, placed = null) {
  if (!nonEmpty(namespace)) return [];
  const units = optionEvidenceUnits(option, placed);
  if (!Array.isArray(units) || units.length === 0) return [];
  const own = nonEmpty(placed?.namespace) ? placed.namespace : null;
  for (const unit of units) {
    if ((unit.namespace ?? own) !== namespace) return [];
  }
  const out = [];
  for (const scope of Array.isArray(scopes) ? scopes : []) {
    if (!isObject(scope) || !nonEmpty(scope.collector) || out.includes(scope.collector)) continue;
    if (units.every((unit) => scopeAdmits(scope.params, unit))) out.push(scope.collector);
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
//                       of that namespace, and with a read of one topic, broker, group or subject
//                       only when it names exactly that one (boundObservedCollectors)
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
    ...(settings.mcpRoot !== undefined ? { mcpRoot: settings.mcpRoot } : {}),
    ...(settings.mcpConfigFile !== undefined ? { mcpConfigFile: settings.mcpConfigFile } : {}),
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
    // it is in another namespace or cannot be read with certainty, and a read of one topic,
    // broker, group or subject only when it names exactly that one. Without them nothing is bound.
    const scopes = Array.isArray(settings.observedScopes) ? settings.observedScopes : null;
    const scopeNamespace = typeof settings.observedNamespace === "string" ? settings.observedNamespace : "";
    const scoredOptions = checks.map((check, position) => {
      // A refused option is evidence-bound to nothing: no read of the run counts for it.
      if (check.refused) return { ...check.scored, observedCollectors: [] };
      const own = typeof check.environment === "string" ? check.environment : "";
      const placed = own && context.environments ? context.environments.find((item) => item?.name === own) : null;
      let credited = null;
      // The write gate places a tool call in no environment. For the reads of a verified run it
      // is in the selected one when its own arguments name that environment and its namespace.
      const called = scopes && selected && own === "" ? toolEnvironment(asked.options[position], selected, context.environments) : null;
      if (called) credited = boundObservedCollectors(asked.options[position], scopes, scopeNamespace, called);
      else if (selected && own !== selected) credited = [];
      else if (scopes) credited = selected ? boundObservedCollectors(asked.options[position], scopes, scopeNamespace, placed) : [];
      // A call that is in the selected environment is also held against its decisions and incidents.
      const where = called ?? placed;
      return {
        ...check.scored,
        environment: called ? selected : own,
        ...(typeof where?.kafka === "string" && where.kafka !== "" ? { cluster: where.kafka } : {}),
        ...(typeof where?.namespace === "string" && where.namespace !== "" ? { namespace: where.namespace } : {}),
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
