// GitOps-first remediation proposals. Given the full text of a Strimzi or Argo
// CD manifest as it should be after a change, this mode checks it with the
// verifier's check_manifest on the proposal gate and, only when the answer is a
// strict pass, shows the checked text and a unified diff against the current
// file. It never builds a live change: its output has no command line, it never
// publishes anything, and a local branch or a folder of files is made only when
// a person at a terminal says yes. What it could not verify is never shown.
//
// decideProposal is the decision, with an injectable clock and verifier
// options. runProposal is the command around it: it reads the inputs, prints,
// asks, records the audit line and only then writes.

import { execFile } from "node:child_process";
import { chmod, lstat, mkdir, mkdtemp, rm, stat, readFile, writeFile } from "node:fs/promises";
import { devNull, tmpdir } from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { hashRequest, recordAudit, resolveAuditDir, serviceFields } from "./audit.mjs";
import { loadJson } from "./clusters.mjs";
import { activeDecisionSection, matchActiveDecisions } from "./memory.mjs";
import { listEnvironments, ownershipEvidence } from "./environments.mjs";
import { loadOptionEvalConfig, resolveOptionScorerOptions } from "./option-eval-config.mjs";
import { optionEvalFields, recordOptionEval } from "./option-eval-trace.mjs";
import { formatAskOptionScore, scoreAskOption } from "./option-scorer.mjs";
import { PVC_KINDS, WORKLOAD_KINDS, workloadRedirect } from "./policy.mjs";
import { applyJudgeToGate, judgeAuditFields, loadRiskJudgeConfig, reviewRisk } from "./risk-judge.mjs";
import { scrubText } from "./scrub.mjs";
import { diffStats, unifiedDiff } from "./unified-diff.mjs";
import { callVerifier, failClosed, formatVerifierReason, holdsCredential, relativeSourcePath, verdictOf } from "./verifier.mjs";
import { looksOpaque, requiredCheckLabel, requiredReadOnlyCheck, safeFindings } from "./verifier-repair.mjs";

const DEFAULT_CHECK_LABEL = "Required read-only check";

// The harness's sentence of a refused decision behind its label, or "".
function requiredCheckText(decision) {
  if (!decision.requiredCheck) return "";
  const label = typeof decision.requiredCheckLabel === "string" ? decision.requiredCheckLabel : DEFAULT_CHECK_LABEL;
  return ` ${label}: ${decision.requiredCheck}`;
}

export const SCHEMA_VERSION = 1;
export const MAX_CHARS = 200000;
export const MAX_DOCUMENTS = 20;
export const MAX_SUMMARY_CHARS = 200;
export const MAX_PATH_CHARS = 200;
// The groups this mode proposes. A Strimzi custom resource lives in one of the
// first three, an Argo CD Application or AppProject in the last.
export const SUPPORTED_GROUPS = Object.freeze(["kafka.strimzi.io", "core.strimzi.io", "access.strimzi.io", "argoproj.io"]);
export const MUTATION = "gitops-commit";

const CLUSTER = /^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$/;
const BRANCH = /^[A-Za-z0-9][A-Za-z0-9._/-]{0,99}$/;
const PATH_TEXT = /^[A-Za-z0-9._@+-]+(?:\/[A-Za-z0-9._@+-]+)*$/;
const NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$/;
const API_VERSION = /^[A-Za-z0-9][A-Za-z0-9.-]*(?:\/[A-Za-z0-9][A-Za-z0-9._-]*)?$/;
const KIND = /^[A-Za-z][A-Za-z0-9]{0,62}$/;
const SUMMARY_FORBIDDEN = /[;&|`<>$\r\n]/;
const CONTROL = /[\u0000-\u001f\u007f-\u009f]/;
// A line that names a Secret, wherever it sits and however it is quoted.
const SECRET_KIND = /["']?\bkind["']?[ \t]*:[ \t]*["']?(?:v1\/)?secrets?\b/i;
// Words that stand for a way to run something. The harness writes none, and a
// model's rationale that holds one is not shown.
const COMMAND_WORD = /(?:^|[^A-Za-z0-9-])(?:kubectl|oc|helm|kafka-[a-z0-9-]*)(?![A-Za-z0-9-])|git push/i;

const APPROVAL_FLAGS = ["yes", "y", "approve", "approved", "auto-approve", "force", "confirm", "assume-yes"];

function plain(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

// ---- arguments ----------------------------------------------------------------------------------------

export function branchNameOk(name) {
  if (typeof name !== "string" || !BRANCH.test(name) || name.includes("..") || name.includes("//")) return false;
  if (name.endsWith("/") || name.endsWith(".") || name.endsWith(".lock") || name === "HEAD") return false;
  return name.split("/").every((part) => !part.startsWith(".") && !part.endsWith(".lock"));
}

export function proposalPathOk(value) {
  if (typeof value !== "string" || value.length > MAX_PATH_CHARS || !relativeSourcePath(value) || !PATH_TEXT.test(value)) return false;
  if (value.split("/").some((part) => part.toLowerCase() === ".git")) return false;
  return !holdsCredential(value);
}

// A one-line note from the operator. It goes only to the optional judge.
export function summaryOk(value) {
  if (typeof value !== "string" || value.trim() === "" || [...value].length > MAX_SUMMARY_CHARS) return false;
  if (CONTROL.test(value) || SUMMARY_FORBIDDEN.test(value)) return false;
  return !holdsCredential(value) && scrubText(value) === value && !looksOpaque(value);
}

// The flags of the command, checked. Every refusal is a plain error line that
// names a flag and never a value.
export function proposeArgs(flags) {
  for (const name of APPROVAL_FLAGS) {
    if (flags[name] !== undefined) throw new Error(`propose takes no --${name} flag. Only a person at a terminal can approve a write, and only by answering its one question.`);
  }
  const text = (name) => {
    const value = flags[name];
    if (value === undefined) return undefined;
    if (typeof value !== "string" || value === "") throw new Error(`--${name} needs a value.`);
    return value;
  };
  const bare = (name) => {
    const value = flags[name];
    if (value === undefined) return false;
    if (value !== true) throw new Error(`--${name} takes no value.`);
    return true;
  };
  const args = {
    cluster: text("cluster"),
    file: text("file"),
    base: text("base"),
    path: text("path"),
    summary: text("summary"),
    config: text("config") ?? "config/clusters.json",
    repo: text("repo"),
    branch: text("branch"),
    outbox: text("outbox") ?? "outbox",
    audit: text("audit"),
    root: text("root"),
    json: bare("json"),
    bundle: bare("bundle"),
    correlationId: text("correlation-id"),
    incidentId: text("incident-id"),
    score: bare("score"),
    optionEvalConfig: text("option-eval-config"),
  };
  if (args.optionEvalConfig !== undefined && !args.score) throw new Error("--option-eval-config goes with --score.");
  if (!args.cluster) throw new Error("propose needs --cluster.");
  if (!args.file) throw new Error("propose needs --file.");
  if (!CLUSTER.test(args.cluster)) throw new Error("--cluster is not a valid environment name.");
  if (args.repo && args.base) throw new Error("--base cannot be used with --repo. The current file is read from HEAD of that clone.");
  if (Boolean(args.repo) !== Boolean(args.branch)) throw new Error("--repo and --branch go together.");
  if (args.branch !== undefined && !branchNameOk(args.branch)) throw new Error("--branch is not a valid new branch name.");
  args.path ??= path.basename(args.file);
  if (!proposalPathOk(args.path)) {
    throw new Error("--path must be a relative path of letters, digits and . _ @ + - with / between parts, with no .. or .git part. Give it with --path.");
  }
  if (args.summary !== undefined && !summaryOk(args.summary)) {
    throw new Error("--summary must be one plain line of at most 200 characters with no credential and none of ; & | ` < > $.");
  }
  return args;
}

// ---- reading the inputs -------------------------------------------------------------------------------

// Text that may be proposed: UTF-8 that is exactly what its bytes say, no NUL,
// not too long. The decoder keeps a byte order mark, so the bytes round trip.
export function decodeInput(buffer, label) {
  let text;
  try {
    text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(buffer);
  } catch {
    throw new Error(`${label} is not valid UTF-8.`);
  }
  if (text.includes("\u0000")) throw new Error(`${label} holds a NUL character.`);
  if (text.length > MAX_CHARS) throw new Error(`${label} is longer than ${MAX_CHARS} characters.`);
  return text;
}

async function readInputFile(file, label) {
  let info;
  try {
    info = await stat(file);
  } catch {
    throw new Error(`${label} could not be read.`);
  }
  if (!info.isFile()) throw new Error(`${label} is not a regular file.`);
  if (info.size > MAX_CHARS * 4) throw new Error(`${label} is longer than ${MAX_CHARS} characters.`);
  let buffer;
  try {
    buffer = await readFile(file);
  } catch {
    throw new Error(`${label} could not be read.`);
  }
  return decodeInput(buffer, label);
}

// ---- the scanner ----------------------------------------------------------------------------------------
// A small, strict reader of the top level of each document. It does not parse
// YAML. Anything it cannot read with certainty is a problem, and a problem is a
// refusal, so a document is never described as something it is not.

const TOP_KEY = /^([A-Za-z_][A-Za-z0-9_.-]*)[ \t]*:(?:[ \t]+(.*))?$/;
const CHILD_KEY = /^ *([A-Za-z_][A-Za-z0-9_./-]*)[ \t]*:(?:[ \t]+(.*))?$/;

// Only a space and a tab are blanks to YAML. JavaScript trim() also strips U+00A0, U+2003 and U+3000,
// which a parser keeps as part of a plain scalar.
function stripBlanks(text) {
  return text.replace(/^[ \t]+/, "").replace(/[ \t]+$/, "");
}

const NON_STRING_PROBLEM = "The value of apiVersion, kind, metadata.name or metadata.namespace would be read by YAML as a number, a boolean, null or a date, so it must be quoted to be a name.";
const YAML_BOOL_OR_NULL = /^(?:y|n|yes|no|on|off|true|false|null|~)$/i;
const YAML_INT = /^[-+]?(?:0[xX][0-9a-fA-F_]+|0[oO][0-7_]+|0[bB][01_]+|[0-9][0-9_]*(?::[0-9]+)*)$/;
const YAML_FLOAT = /^[-+]?(?:[0-9][0-9_]*(?:\.[0-9_]*)?|\.[0-9_]+)(?:[eE][-+]?[0-9]+)?$/;
const YAML_FLOAT_60 = /^[-+]?[0-9][0-9_]*(?::[0-9]+)+\.[0-9_]*$/;
const YAML_INF_NAN = /^[-+]?\.(?:inf|nan)$/i;
const YAML_DATE = /^[0-9]{4}-[0-9]{1,2}-[0-9]{1,2}(?:[Tt ].*)?$/;

// True when YAML 1.1 would not read this plain scalar as a string. When in doubt it says true.
function plainIsNotString(value) {
  return [YAML_BOOL_OR_NULL, YAML_INT, YAML_FLOAT, YAML_FLOAT_60, YAML_INF_NAN, YAML_DATE].some((pattern) => pattern.test(value));
}

// { text, plain } or null when the value cannot be read with certainty.
function scalarOf(rest) {
  if (typeof rest !== "string") return null;
  const value = stripBlanks(rest);
  if (value.startsWith('"')) {
    const text = /^"([^"\\]*)"[ \t]*(?:#.*)?$/.exec(value)?.[1];
    return text === undefined ? null : { text, plain: false };
  }
  if (value.startsWith("'")) {
    const text = /^'([^']*)'[ \t]*(?:#.*)?$/.exec(value)?.[1];
    return text === undefined ? null : { text, plain: false };
  }
  const plainValue = stripBlanks(value.replace(/[ \t]+#.*$/, ""));
  if (plainValue === "" || plainValue.startsWith("#") || /^[[{&*!|>%@`'"]/.test(plainValue) || /:(?:[ \t]|$)/.test(plainValue)) return null;
  return { text: plainValue, plain: true };
}

function blank(line) {
  return /^[ \t]*$/.test(line) || /^[ \t]*#/.test(line);
}

// The children of the "metadata" mapping at one indent, or null when it is not a plain block mapping.
function metadataChildren(lines, start) {
  const children = new Map();
  let indent = null;
  for (let index = start + 1; index < lines.length; index += 1) {
    const line = lines[index];
    if (blank(line)) continue;
    if (!/^[ \t]/.test(line)) break;
    if (line.startsWith("\t")) return null;
    const lead = /^ */.exec(line)[0].length;
    indent ??= lead;
    if (lead < indent) return null;
    if (lead > indent) continue;
    const found = CHILD_KEY.exec(line);
    if (!found || children.has(found[1])) return null;
    children.set(found[1], { rest: found[2] ?? "", index, lead });
  }
  return children;
}

const START_PROBLEM = "The top level of a document must start at the first column.";
const CONTINUED_PROBLEM = "The value of apiVersion, kind, metadata.name or metadata.namespace runs on to a deeper line, so it cannot be read with certainty.";

// The first line of a document that is not blank and not a comment starts at the first column.
function startsAtFirstColumn(lines) {
  const first = lines.find((line) => !blank(line));
  return first === undefined || !/^[ \t]/.test(first);
}

// True when the next line that holds content is indented deeper than the key line, which a parser may
// read as a longer value.
function continuesBelow(lines, index, lead) {
  for (let next = index + 1; next < lines.length; next += 1) {
    if (blank(lines[next])) continue;
    return /^[ \t]*/.exec(lines[next])[0].length > lead;
  }
  return false;
}

// { apiVersion, kind, name, namespace }, { problem } or null when the top level cannot be read.
function readDocument(lines) {
  const top = new Map();
  for (let index = 0; index < lines.length; index += 1) {
    const line = lines[index];
    if (blank(line) || /^[ \t]/.test(line)) continue;
    const found = TOP_KEY.exec(line);
    if (!found || top.has(found[1])) return null;
    top.set(found[1], { rest: found[2] ?? "", index });
  }
  const apiScalar = scalarOf(top.get("apiVersion")?.rest);
  const kindScalar = scalarOf(top.get("kind")?.rest);
  const metadata = top.get("metadata");
  if (!apiScalar || !API_VERSION.test(apiScalar.text) || !kindScalar || !KIND.test(kindScalar.text) || !metadata) return null;
  if (stripBlanks(metadata.rest.replace(/^#.*$/, "")) !== "") return null;
  const children = metadataChildren(lines, metadata.index);
  if (!children) return null;
  const nameScalar = scalarOf(children.get("name")?.rest);
  if (!nameScalar || !NAME.test(nameScalar.text)) return null;
  const namespaceScalar = children.has("namespace") ? scalarOf(children.get("namespace").rest) : null;
  if (children.has("namespace") && (!namespaceScalar || !NAME.test(namespaceScalar.text))) return null;
  for (const scalar of [apiScalar, kindScalar, nameScalar, namespaceScalar]) {
    if (scalar?.plain && plainIsNotString(scalar.text)) return { problem: NON_STRING_PROBLEM };
  }
  const apiVersion = apiScalar.text;
  const kind = kindScalar.text;
  const name = nameScalar.text;
  const namespace = namespaceScalar ? namespaceScalar.text : null;
  if (continuesBelow(lines, top.get("apiVersion").index, 0) || continuesBelow(lines, top.get("kind").index, 0)) return { problem: CONTINUED_PROBLEM };
  for (const key of ["name", "namespace"]) {
    const child = children.get(key);
    if (child && continuesBelow(lines, child.index, child.lead)) return { problem: CONTINUED_PROBLEM };
  }
  return { apiVersion, kind, name, namespace };
}

// A YAML parser breaks a line on more than a line feed and lets a quoted value or a flow collection run
// over several lines, so a file can show this scanner one kind and a parser another. Text that could
// do that is refused before it is read, and the verifier's own parser is the second check.
const LONE_CR = /\r(?!\n)/;
// The byte order mark, from its code point so that the source holds no invisible character.
const BOM = String.fromCharCode(0xfeff);
const BOM_AT_START = new RegExp(`^${BOM}`);
// U+0085 is a C1 control and is refused with them. U+2028 and U+2029 are built from their code points.
const UNICODE_BREAK = new RegExp(`[${String.fromCharCode(0x2028, 0x2029)}]`);
// A C0 control other than tab, line feed and the carriage return of a CRLF pair.
// U+007F (delete) is refused with them.
const C0_CONTROL = /[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/;
const C1_CONTROL = /[\u0080-\u009f]/;

function oddCharacters(text) {
  if (LONE_CR.test(text)) return "The file holds a carriage return that is not part of a line ending.";
  if (UNICODE_BREAK.test(text)) return "The file holds a line separator (U+0085, U+2028 or U+2029) that a YAML parser reads as a line break.";
  if (C0_CONTROL.test(text) || C1_CONTROL.test(text)) return "The file holds a control character.";
  if (text.includes(BOM)) return "The file holds a byte order mark that is not at its start.";
  return null;
}

// True when a value that starts with [ or { closes on its own line (a trailing comment is fine).
function flowClosed(value) {
  const stack = [];
  let quote = null;
  for (let index = 0; index < value.length; index += 1) {
    const char = value[index];
    if (quote) {
      if (quote === '"' && char === "\\") index += 1;
      else if (char === quote) {
        if (quote === "'" && value[index + 1] === "'") index += 1;
        else quote = null;
      }
    } else if (char === '"' || char === "'") {
      quote = char;
    } else if (char === "[" || char === "{") {
      stack.push(char === "[" ? "]" : "}");
    } else if (char === "]" || char === "}") {
      if (stack.pop() !== char) return false;
      if (stack.length === 0) return /^[ \t]*(?:#.*)?$/.test(value.slice(index + 1));
    } else if (char === "#" && (index === 0 || /[ \t]/.test(value[index - 1]))) {
      return false;
    }
  }
  return false;
}

// Whether a value on a key line ends on that line: a quote that opens must close, and so must a flow collection.
function endsOnItsLine(rest) {
  const value = String(rest ?? "").trim();
  if (value.startsWith('"')) return /^"(?:[^"\\]|\\.)*"[ \t]*(?:#.*)?$/.test(value);
  if (value.startsWith("'")) return /^'(?:[^']|'')*'[ \t]*(?:#.*)?$/.test(value);
  if (value.startsWith("[") || value.startsWith("{")) return flowClosed(value);
  return true;
}

const IDENTITY_KEYS = ["apiVersion", "kind", "metadata", "name", "namespace"];
const MULTILINE_PROBLEM = "A quoted value or a flow collection runs over more than one line, so the file cannot be read with certainty.";
const TAB_PROBLEM = "A line is indented with a tab, so the file cannot be read with certainty.";
const CLOSED_DOUBLE_KEY = /^"(?:[^"\\]|\\.)*"[ \t]*:(?:[ \t]+|$)/;
const CLOSED_SINGLE_KEY = /^'(?:[^']|'')*'[ \t]*:(?:[ \t]+|$)/;
const PLAIN_KEY = /^.*?:(?:[ \t]+|$)/;

// What a line holds as its value, as far as a YAML parser would start one. It strips, in a loop and in
// any order, sequence markers, the complex-key indicators, tags, anchors and keys, so that the quote or
// the bracket that is left is the one a parser would open.
function valueOfLine(line) {
  let rest = line.replace(/^ +/, "");
  for (;;) {
    const marker = /^(?:[-?:]|[!&]\S*)(?:[ \t]+|$)/.exec(rest);
    if (marker) {
      rest = rest.slice(marker[0].length);
      continue;
    }
    // A quote or a bracket that opens here is a value, unless it is a quoted key that closes on the line.
    const quoted = /^["'[{]/.test(rest);
    const key = CLOSED_DOUBLE_KEY.exec(rest) ?? CLOSED_SINGLE_KEY.exec(rest) ?? (quoted ? null : PLAIN_KEY.exec(rest));
    // A colon inside a trailing comment is not a key.
    if (!key || /(?:^|[ \t])#/.test(key[0])) return rest;
    rest = rest.slice(key[0].length);
  }
}

// A fixed sentence when a line of the document could start a quote or a flow collection that does not end
// on that line, since a parser lets one run over lines at any indentation, or when a line is tab-indented.
// It looks at every line, a block scalar's too, and refuses what only looks like an unclosed quote: it fails closed.
// A block scalar on a key that names the document is refused too, as it is not read.
function runsOver(lines) {
  const refuse = (name) => `The value of ${name} is a block scalar, so it cannot be read with certainty.`;
  for (const line of lines) {
    if (blank(line)) continue;
    if (/^[ \t]*\t/.test(line)) return TAB_PROBLEM;
    if (!endsOnItsLine(valueOfLine(line))) return MULTILINE_PROBLEM;
  }
  for (let index = 0; index < lines.length; index += 1) {
    const found = blank(lines[index]) || /^[ \t]/.test(lines[index]) ? null : TOP_KEY.exec(lines[index]);
    if (!found) continue;
    const rest = found[2] ?? "";
    if (IDENTITY_KEYS.includes(found[1]) && /^[|>]/.test(stripBlanks(rest))) return refuse(found[1]);
    if (found[1] === "metadata") {
      const children = metadataChildren(lines, index);
      if (!children) continue;
      for (const [name, value] of children) {
        if (IDENTITY_KEYS.includes(name) && /^[|>]/.test(stripBlanks(value.rest))) return refuse(`metadata.${name}`);
      }
    }
  }
  return null;
}

// { documents } or { problem }. The problem is a fixed sentence.
export function scanDocuments(text) {
  // A byte order mark at the very start is skipped, as a parser skips it.
  const whole = String(text).replace(BOM_AT_START, "");
  const odd = oddCharacters(whole);
  if (odd) return { problem: odd };
  const lines = whole.split("\n").map((line) => (line.endsWith("\r") ? line.slice(0, -1) : line));
  const groups = [[]];
  for (const line of lines) {
    if (line.startsWith("---")) {
      if (!/^---[ \t]*(?:#.*)?$/.test(line)) return { problem: "A line starts with --- but is not a plain document separator." };
      groups.push([]);
    } else if (line.startsWith("...") || line.startsWith("%")) {
      return { problem: "The file holds a YAML directive or an end marker that this mode does not read." };
    } else {
      groups.at(-1).push(line);
    }
  }
  const held = groups.filter((group) => group.some((line) => !blank(line)));
  if (held.length === 0) return { problem: "The file holds no document." };
  if (held.length > MAX_DOCUMENTS) return { problem: `The file holds more than ${MAX_DOCUMENTS} documents.` };
  const documents = [];
  for (const group of held) {
    if (!startsAtFirstColumn(group)) return { problem: START_PROBLEM };
    const over = runsOver(group);
    if (over) return { problem: over };
    const found = readDocument(group);
    if (!found) return { problem: "A document has no apiVersion, kind and metadata.name that can be read at its top level." };
    if (found.problem) return { problem: found.problem };
    documents.push(found);
  }
  return { documents };
}

export function apiGroup(apiVersion) {
  const slash = apiVersion.indexOf("/");
  return slash === -1 ? "" : apiVersion.slice(0, slash);
}

// ---- who owns the kind --------------------------------------------------------------------------------
// The invariants and the owner wording are the write gate's, in src/policy.mjs.

const OWNED = Object.freeze({
  pvc: Object.freeze({
    invariant: "ksre:ownership-invariant/R2",
    target: "the owning KafkaNodePool or Kafka custom resource (a storage change goes through it)",
    reason: "A PersistentVolumeClaim is owned by the Strimzi operator.",
  }),
  // A Pod has no ownership invariant in the pinned ontology, so its rule stays harness-local.
  pod: Object.freeze({
    invariant: "harness:operator-managed-workload",
    target: "the owning Strimzi custom resource (ask for a rolling restart with the strimzi.io/manual-rolling-update annotation)",
    reason: "A Pod is owned by the Strimzi operator.",
  }),
});

export function ownedKind(kind) {
  const word = String(kind).toLowerCase();
  if (PVC_KINDS.has(word)) return OWNED.pvc;
  // A StatefulSet is R4 and a StrimziPodSet is R5, with the write gate's own wording.
  if (WORKLOAD_KINDS.has(word)) return workloadRedirect([word]);
  if (word === "pod" || word === "pods") return OWNED.pod;
  return null;
}

// ---- the decision ---------------------------------------------------------------------------------------

// The id of a proposal: the hash of its canonical form. base is null for a new file.
export function proposalId({ base, cluster, path: filePath, proposed }) {
  return hashRequest({ base: typeof base === "string" ? base : null, environment: cluster, path: filePath, proposed });
}

function holdsSecretOrCredential(text) {
  return SECRET_KIND.test(text) || holdsCredential(text);
}

// A strict pass of check_manifest for a proposal, and nothing else. It is not
// permitsExecution, which needs the tool-execution gate and means "may run".
export function strictProposalPass(reply) {
  const envelope = reply?.envelope;
  if (reply?.sent !== true || !plain(envelope) || envelope.tool !== "check_manifest") return false;
  if (envelope.grants_write_authority !== false || !plain(envelope.result)) return false;
  const result = envelope.result;
  return result.verdict === "pass"
    && result.deterministic_verdict === "pass"
    && result.gate_context === "proposal"
    && Array.isArray(result.violations) && result.violations.length === 0
    && (result.claim_status === "observed" || result.claim_status === "cited")
    && result.quarantined === false
    && result.failure_mode === undefined
    && result.judge === undefined;
}

// The verifier's reason, withheld in the way the report code withholds one: a
// rule may hold up to 200 free characters, so one that looks like a credential
// or an opaque token is replaced by a fixed sentence.
export function verifierReason(envelope) {
  const reason = formatVerifierReason(envelope);
  if (!holdsCredential(reason) && !looksOpaque(reason)) return reason;
  const verdict = ["pass", "repair", "block", "escalate"].includes(envelope?.result?.verdict) ? envelope.result.verdict : "none";
  return `Verifier verdict ${verdict}. The verifier's codes and rules were withheld because they held a credential or an opaque token.`;
}

function verificationOf(reply) {
  const envelope = plain(reply?.envelope) ? reply.envelope : null;
  return {
    called: reply?.sent === true,
    service: reply?.service ?? null,
    tool: "check_manifest",
    mutation: MUTATION,
    ...verdictOf(envelope),
  };
}

function targetsOf(documents) {
  return documents.map((item) => ({ api_version: item.apiVersion, kind: item.kind, name: item.name, namespace: item.namespace }));
}

function idleJudge(enabled) {
  return { enabled, called: false, status: null, verdict: null, effect: "none", concerns: [], rationale: null };
}

function refusal(base, word, stage, reason, extra = {}) {
  return { ...base, word, stage, reason, verified: false, patch: null, ...extra };
}

function reasonClassOf(outcome) {
  if (outcome.status === "escalate") return "the judge raised a concern";
  if (outcome.status === "failed") return "the judge did not answer, or its answer was not usable";
  return "the review could not be completed";
}

function counts(text) {
  return String(text).split("\n").length;
}

// What the optional judge is told: validated fields only, never manifest text.
function judgeInputs(documents, cluster, summary, stats) {
  const first = documents[0];
  const fits = (value) => typeof value === "string" && NAME.test(value);
  const target = {};
  if (fits(first.kind)) target.kind = first.kind;
  if (fits(first.name)) target.name = first.name;
  if (fits(first.namespace)) target.namespace = first.namespace;
  const where = first.namespace ? ` in namespace ${first.namespace}` : "";
  const sentence = `Commit a change to the ${first.kind} ${first.name}${where} for environment ${cluster} to the GitOps repository.`;
  const proposal = {
    kind: "mutation",
    summary: summary ? `${sentence} Operator note: ${summary}` : sentence,
    ...(Object.keys(target).length ? { target } : {}),
    steps: [
      "Review the diff.",
      "Commit it on a branch of the GitOps repository.",
      "Open a pull request for the owner to merge.",
    ],
  };
  const context = {
    notes: [`The change holds ${documents.length} document(s), adds ${stats.added} line(s) and removes ${stats.removed} line(s).`],
  };
  return { proposal, context };
}

// What the scorer is told about a proposal besides the caller's own context: the environment
// when the config holds it, its Kafka cluster and namespace, and the decisions and episodes a
// caller already loaded. With options.memoryDir the scorer reads the rest from disk itself.
// The caller's context is copied property by property, so a getter in it stays a getter for
// the scorer to refuse. A field the caller set is never replaced.
function scoringContext(input, options, decision) {
  const base = input.context && typeof input.context === "object" && !Array.isArray(input.context) ? input.context : {};
  const context = Object.create(Object.getPrototypeOf(base), Object.getOwnPropertyDescriptors(base));
  const add = (name, value) => {
    if (value === undefined || value === null || value === "" || Object.hasOwn(context, name)) return;
    Object.defineProperty(context, name, { value, enumerable: true, writable: true, configurable: true });
  };
  if (decision.environment?.matched === true) {
    const found = (Array.isArray(input.environments) ? input.environments : []).find((item) => item?.name === input.cluster) ?? null;
    add("environment", input.cluster);
    add("cluster", typeof found?.kafka === "string" ? found.kafka : "");
    add("namespace", typeof found?.namespace === "string" ? found.namespace : "");
  }
  for (const name of ["activeDecisions", "pastIncidents", "findingKeys", "resources"]) {
    const given = options[name] ?? input[name];
    if (Array.isArray(given)) add(name, given);
  }
  return context;
}

// The whole decision, in the order the brief fixes, first match wins. input:
// { cluster, proposed, base (text or null), path, summary, environments (listEnvironments),
//   judgeConfig }. options: { now, verifier } where verifier is the options of callVerifier.
//
// options.optionScorer (or input.includeOptionScore: true) also asks for the Risk and Solves
// numbers of src/option-scorer.mjs, as decision.optionScore. Without it the decision is exactly
// what it was. The score never changes the word. A refused proposal is scored from its word
// alone: no manifest text is read for it and no backend is asked. A scored proposal on an
// environment the config holds is also held against that environment's memory: the decisions
// in force and the confirmed episodes in options.memoryDir (or input.memoryDir), and any rows
// given as activeDecisions and pastIncidents.
export async function decideProposal(input, options = {}) {
  const decision = await decideWord(input, options);
  const scorer = options.optionScorer ?? input.optionScorer;
  if (!scorer && input.includeOptionScore !== true) return decision;
  let optionScore = null;
  try {
    const refused = decision.word !== "allow" && decision.word !== "ask";
    const settings = scorer && typeof scorer === "object" ? scorer : {};
    const memoryDir = options.memoryDir ?? input.memoryDir;
    optionScore = refused
      ? await scoreAskOption({ kind: "gitops-proposal", decisionAction: decision.word })
      : await scoreAskOption({
        kind: "gitops-proposal",
        decisionAction: decision.word,
        manifest: input.proposed,
        base: typeof input.base === "string" ? input.base : undefined,
        diff: decision.patch?.diff,
        summary: input.summary,
        targets: decision.targets,
      }, scoringContext(input, options, decision), typeof memoryDir === "string" && memoryDir !== ""
        ? { ...settings, memoryDir, now: options.now instanceof Date ? options.now : new Date() }
        : settings);
  } catch {
    // Not scored. The decision stands as it is.
  }
  return optionScore ? { ...decision, optionScore } : decision;
}

async function decideWord(input, options = {}) {
  const { cluster, proposed, path: filePath, summary, judgeConfig } = input;
  const base = typeof input.base === "string" ? input.base : null;
  const environments = Array.isArray(input.environments) ? input.environments : [];
  const now = options.now instanceof Date ? options.now : new Date();
  const verifierOptions = options.verifier ?? {};
  const id = proposalId({ base, cluster, path: filePath, proposed });
  const judgeOff = idleJudge(judgeConfig?.enabled === true);
  const found = environments.find((item) => item.name === cluster) ?? null;
  const environment = {
    name: cluster,
    matched: Boolean(found),
    gitopsManaged: found?.ownership?.gitopsManaged === true,
    gitopsController: found?.ownership?.gitopsController || "",
    ownership: null,
  };
  const start = { id, environment, targets: [], documents: [], verification: null, judge: judgeOff, redirect: null, requiredCheck: null };

  // 2. A credential or a Secret in the proposed text or in the base. Nothing is sent, nothing is shown.
  if (holdsSecretOrCredential(proposed) || (base !== null && holdsSecretOrCredential(base))) {
    return refusal(start, "block", "credential", "The proposed file or the current file holds a credential or a Secret. Nothing was sent to the verifier, and neither file is shown.", {
      requiredCheck: requiredReadOnlyCheck("manifest", { codes: ["ksre:violation-category/secret-exposure"], rules: [], findings: [] }),
    });
  }

  // 3. Every document must be identified before it can be checked.
  const scanned = scanDocuments(proposed);
  if (scanned.problem) {
    return refusal(start, "block", "unreadable", `${scanned.problem} A document that cannot be identified cannot be verified.`, {
      requiredCheck: requiredReadOnlyCheck("manifest", { findings: [] }),
    });
  }
  const documents = scanned.documents;
  const targets = targetsOf(documents);
  const known = { ...start, documents, targets };

  // 4. What the Strimzi operator owns is not proposed here.
  for (const item of documents) {
    const owner = ownedKind(item.kind);
    if (owner) {
      return refusal(known, "redirect", "owner", `${owner.reason} Do not propose it here (${owner.invariant}). Change ${owner.target} instead.`, {
        redirect: { invariant: owner.invariant, target: owner.target },
      });
    }
  }

  // 5. Only Strimzi and Argo CD manifests.
  if (documents.some((item) => !SUPPORTED_GROUPS.includes(apiGroup(item.apiVersion)))) {
    return refusal(known, "block", "group", "This mode proposes Strimzi and Argo CD manifests only. A document is in another API group, so it is not checked and not proposed.", {
      requiredCheck: requiredReadOnlyCheck("manifest", { findings: [] }),
    });
  }

  // 6. Fresh ownership evidence for the environment.
  if (!found) {
    return refusal(known, "deny", "environment", `Environment ${cluster} is not in the config, so there is no ownership evidence. The proposal is refused until the environment is recorded.`);
  }
  const evidence = ownershipEvidence([found], now);
  environment.ownership = evidence.state;
  if (evidence.state !== "fresh") {
    return refusal(known, "deny", "ownership", `Ownership evidence for ${cluster} is ${evidence.state}. The proposal is refused until it is recorded or renewed.`);
  }

  // 7. A GitOps repository must exist.
  if (!evidence.gitopsManaged) {
    return refusal(known, "deny", "gitops", `Environment ${cluster} does not say gitopsManaged: true in its ownership block, so there is no GitOps repository to commit to. Record where its resources live in that block first.`);
  }

  // 8. The verifier, on the proposal gate, for the exact text.
  let reply;
  try {
    reply = await callVerifier("check_manifest", { manifest_yaml: proposed, mutation: MUTATION, gate_context: "proposal" }, verifierOptions);
  } catch {
    reply = { envelope: failClosed("check_manifest", "proposal", "malformed"), sent: false };
  }
  const verification = verificationOf(reply);
  const verified = strictProposalPass(reply);
  if (!verified) {
    const envelope = plain(reply?.envelope) ? reply.envelope : failClosed("check_manifest", "proposal", "malformed");
    const detail = reply?.sent === true ? "" : " The verifier was not reached.";
    const strict = verification.verdict === "pass" ? " That is not a strict pass for a proposal." : "";
    // An observed precondition failure or an outstanding human approval names
    // no missing read-only check, so the sentence is not called one. The label
    // is kept only when it is not the usual one. escalate, like repair and
    // block, is a block here: nothing but a strict pass is proposed.
    const label = requiredCheckLabel(verification, envelope);
    return refusal({ ...known, verification }, "block", "verifier", `The verifier did not pass the proposed manifest. ${verifierReason(envelope)}${strict}${detail}`, {
      requiredCheck: requiredReadOnlyCheck("manifest", { ...verification, findings: safeFindings(envelope) }, envelope),
      ...(label === DEFAULT_CHECK_LABEL ? {} : { requiredCheckLabel: label }),
    });
  }

  // 9. Verified. The diff is of the bytes that were verified, then the optional judge.
  const diff = unifiedDiff(base, proposed, { path: filePath });
  const stats = diffStats(diff);
  const patch = { path: filePath, manifest_yaml: proposed, diff, lines_added: stats.added, lines_removed: stats.removed };
  const { proposal, context } = judgeInputs(documents, cluster, summary, stats);
  const outcome = await reviewRisk({
    config: judgeConfig,
    gateWord: "allow",
    envelope: reply.envelope,
    gateContext: "proposal",
    proposal,
    context,
  }, verifierOptions);
  const applied = applyJudgeToGate("allow", outcome);
  const base9 = { ...known, verification, judge: outcome, verified: true, patch, stage: "verified" };
  if (applied.action === "allow") {
    return { ...base9, word: "allow", reason: "The proposed manifest passed the verifier. The patch below is for review. Nothing was applied and nothing was written." };
  }
  return {
    ...base9,
    word: "ask",
    stage: "judge",
    reason: `The proposed manifest passed the verifier, and the risk judge asks for a person to confirm it (${reasonClassOf(outcome)}). A person must confirm the patch before it is used.`,
  };
}

// ---- output ----------------------------------------------------------------------------------------------

function judgeView(outcome) {
  if (!outcome?.enabled) return { state: "not-enabled", reasonClass: null, line: "Judge: not enabled." };
  if (outcome.effect === "none" && !outcome.called) return { state: "not-asked", reasonClass: null, line: "Judge: not asked." };
  const concerns = Array.isArray(outcome.concerns) && outcome.concerns.length ? ` (concerns: ${outcome.concerns.join(", ")})` : "";
  if (outcome.effect === "none") return { state: "pass", reasonClass: null, line: "Judge: pass." };
  if (outcome.effect === "warn") return { state: "warn", reasonClass: null, line: `Judge: warn${concerns}.` };
  const reasonClass = reasonClassOf(outcome);
  return { state: "escalate", reasonClass, line: `Judge: escalate${concerns}, because ${reasonClass}.` };
}

// Model text is data. A line that names a command is not shown at all.
function rationaleOf(outcome) {
  const raw = typeof outcome?.rationale === "string" ? outcome.rationale.replace(/\s+/g, " ").trim() : "";
  if (raw === "") return null;
  return COMMAND_WORD.test(raw) ? "(withheld: it named a command)" : raw;
}

function environmentLine(environment) {
  if (!environment.matched) return `Environment: ${environment.name} (not in the config)`;
  const controller = environment.gitopsController ? `GitOps controller: ${environment.gitopsController}` : "GitOps controller: not named";
  return `Environment: ${environment.name} (${environment.gitopsManaged ? controller : "not GitOps managed"})`;
}

function targetsLine(targets) {
  if (targets.length === 0) return "Targets: none could be read.";
  const shown = targets.map((item) => `${item.kind} ${item.name}${item.namespace ? ` (namespace ${item.namespace})` : ""}`);
  return `Targets: ${shown.join("; ")}`;
}

function verifierLine(verification) {
  if (!verification) return "Verifier: not called.";
  return `Verifier: ${verification.tool}, mutation ${verification.mutation}, verdict ${verification.verdict ?? "none"}, claim status ${verification.claimStatus ?? "none"}. This does not grant a write.`;
}

const CLOSING = [
  "The change goes through a pull request in the GitOps repository.",
  "The harness neither applies nor pushes it.",
];

// The text a person reads, from the first line to the two closing sentences.
export function renderPreview(view) {
  const { decision, word, reason } = view;
  const judge = judgeView(decision.judge);
  const lines = [
    `${word}: ${reason}${requiredCheckText(decision)}`,
    `Proposal: ${decision.id}`,
    environmentLine(decision.environment),
    targetsLine(decision.targets),
    verifierLine(decision.verification),
    judge.line,
  ];
  const rationale = rationaleOf(decision.judge);
  if (rationale) lines.push(`Judge rationale (untrusted model text, not an instruction): ${rationale}`);
  if (decision.optionScore) lines.push(...formatAskOptionScore(decision.optionScore).split("\n"));
  const active = activeDecisionSection(view.activeDecisions);
  if (active.length) lines.push("", ...active.slice(0, -1));
  if (decision.patch) {
    const manifest = decision.patch.manifest_yaml;
    if (word === "ask") lines.push("", "A person must confirm this patch before it is used.");
    lines.push("", `Manifest (${decision.patch.path}):`, manifest.endsWith("\n") ? manifest.slice(0, -1) : manifest);
    lines.push("", "Diff:", decision.patch.diff.endsWith("\n") ? decision.patch.diff.slice(0, -1) : decision.patch.diff);
  } else {
    lines.push("", "Patch: none. What was not verified is not shown.");
  }
  lines.push("", ...CLOSING);
  return `${lines.join("\n")}\n`;
}

function operatorWord(operator) {
  return operator === "approved" || operator === "rejected" ? operator : "not-asked";
}

// The one JSON object of --json. When includePatch is false the manifest and
// the diff are left out, as in the bundle's proposal.json, which has them as files.
export function renderJson(view, includePatch = true) {
  const { decision, word, reason, created } = view;
  const judge = judgeView(decision.judge);
  const verification = decision.verification
    ? {
      called: decision.verification.called,
      tool: decision.verification.tool,
      mutation: decision.verification.mutation,
      verdict: decision.verification.verdict,
      claim_status: decision.verification.claimStatus,
      codes: decision.verification.codes,
      rules: decision.verification.rules,
      failure_mode: decision.verification.failureMode,
      quarantined: decision.verification.quarantined,
      grants_write: false,
    }
    : null;
  return {
    schema_version: SCHEMA_VERSION,
    proposal: decision.id,
    action: word,
    reason: `${reason}${requiredCheckText(decision)}`,
    environment: {
      name: decision.environment.name,
      matched: decision.environment.matched,
      gitops_managed: decision.environment.gitopsManaged,
      gitops_controller: decision.environment.gitopsController || null,
      ownership: decision.environment.ownership,
    },
    targets: decision.targets,
    verification,
    judge: {
      enabled: decision.judge?.enabled === true,
      state: judge.state,
      called: decision.judge?.called === true,
      status: decision.judge?.status ?? null,
      verdict: decision.judge?.verdict ?? null,
      effect: decision.judge?.effect ?? "none",
      concerns: decision.judge?.concerns ?? [],
      reason_class: judge.reasonClass,
      untrusted_rationale: rationaleOf(decision.judge),
    },
    patch: decision.patch
      ? { path: decision.patch.path, ...(includePatch ? { manifest_yaml: decision.patch.manifest_yaml, diff: decision.patch.diff } : {}) }
      : null,
    created: created ?? { operator: "not-asked", bundle: null, branch: null, note: null },
    ...(decision.optionScore ? { optionScore: optionScoreView(decision.optionScore) } : {}),
  };
}

// The Risk and Solves numbers of a decision that asked for them, with their bands and drivers.
function optionScoreView(score) {
  return {
    riskPercent: score.riskPercent,
    riskBand: score.riskBand,
    riskDriver: scrubText(String(score.riskDriver ?? "")),
    floorPercent: score.floorPercent,
    solvesPercent: score.solvesPercent,
    solvesBand: score.solvesBand,
    solvesDriver: scrubText(String(score.solvesDriver ?? "")),
    ceilingPercent: score.ceilingPercent,
    backend: score.backend,
    backendUsed: score.backendUsed === true,
    reason: score.reason ?? null,
  };
}

// ---- the audit record --------------------------------------------------------------------------------------

export function auditFields(decision, word, operator, join = {}) {
  const verification = decision.verification;
  return {
    event: "proposal",
    source: "cli",
    tool: "propose",
    requestKind: "proposal",
    requestHash: decision.id,
    // An unknown name is operator free text. Only a name from the config is recorded.
    environment: decision.environment.matched ? [decision.environment.name] : null,
    environmentMatched: decision.environment.matched,
    gate: {
      action: word,
      ownership: decision.environment.ownership,
      redirectInvariant: decision.redirect?.invariant,
    },
    verifier: verification
      ? {
        called: verification.called,
        reviewed: true,
        tool: "check_manifest",
        verdict: verification.verdict,
        claimStatus: verification.claimStatus,
        codes: verification.codes,
        rules: verification.rules,
        failureMode: verification.failureMode,
      }
      : { called: false, reviewed: false },
    service: serviceFields(verification),
    judge: judgeAuditFields(decision.judge),
    finalVerdict: word,
    operator: operatorWord(operator),
    correlationId: join.correlationId,
    incidentId: join.incidentId,
  };
}

// ---- the writes a person approves ------------------------------------------------------------------------
// Only these git subcommands are ever run, all of them local. A runner that is
// handed anything else refuses.

export const GIT_SUBCOMMANDS = Object.freeze([
  "rev-parse", "ls-tree", "cat-file", "hash-object", "read-tree", "update-index", "write-tree", "commit-tree", "update-ref",
]);
const GIT_ENV_DROPPED = [
  "GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES",
  "GIT_COMMON_DIR", "GIT_NAMESPACE", "GIT_PREFIX",
];
const GIT_TIMEOUT_MS = 30000;
const GIT_OUTPUT_BYTES = 8 * 1024 * 1024;

function gitEnvironment(env, extra = {}) {
  const copy = { ...(env ?? process.env) };
  for (const name of GIT_ENV_DROPPED) delete copy[name];
  return { ...copy, GIT_TERMINAL_PROMPT: "0", ...extra };
}

// Runs git with an argument list and no shell, with hooks switched off, in the
// clone. Resolves to the output buffers and rejects on a non-zero exit.
export function runGit(repo, args, { input, env = {} } = {}) {
  return new Promise((resolve, reject) => {
    const child = execFile("git", ["-c", `core.hooksPath=${devNull}`, "-c", "core.fsmonitor=false", "-C", repo, ...args], {
      env: gitEnvironment(env.base, env.extra),
      encoding: "buffer",
      maxBuffer: GIT_OUTPUT_BYTES,
      timeout: GIT_TIMEOUT_MS,
    }, (error, stdout, stderr) => (error ? reject(error) : resolve({ stdout, stderr })));
    child.stdin.on("error", () => undefined);
    child.stdin.end(input);
  });
}

// A runner for one clone. options: { runGit (a replacement runner, for tests), gitEnv (the whole environment) }.
function gitFor(repo, options = {}) {
  const run = options.runGit ?? runGit;
  return async (args, { input, extra } = {}) => {
    if (!Array.isArray(args) || !GIT_SUBCOMMANDS.includes(args[0])) throw new Error("That git subcommand is not used by the proposal mode.");
    const { stdout } = await run(repo, args, { input, env: { base: options.gitEnv, extra } });
    return stdout;
  };
}

const text = (buffer) => buffer.toString("utf8").trim();

// A read-only look at the clone: it is a work tree, it has a commit, the branch is free, and the
// current text of the file at HEAD. Everything an error says is fixed text.
export async function inspectRepo(repo, branch, filePath, options = {}) {
  const git = gitFor(repo, options);
  try {
    if (text(await git(["rev-parse", "--is-inside-work-tree"])) !== "true") throw new Error("not a work tree");
  } catch {
    throw new Error("--repo is not a Git work tree.");
  }
  let head;
  try {
    head = text(await git(["rev-parse", "--verify", "HEAD"]));
  } catch {
    head = "";
  }
  if (!/^[0-9a-f]{40}(?:[0-9a-f]{24})?$/.test(head)) throw new Error("--repo has no commit to propose against.");
  let exists = true;
  try {
    await git(["rev-parse", "--verify", "--quiet", `refs/heads/${branch}`]);
  } catch {
    exists = false;
  }
  if (exists) throw new Error("--branch already exists in --repo. Name a new branch.");
  let listing;
  try {
    listing = (await git(["ls-tree", "-z", "--full-tree", "HEAD", "--", filePath])).toString("utf8");
  } catch {
    throw new Error("The current file could not be read from HEAD of --repo.");
  }
  const entry = listing.split("\u0000").filter(Boolean).map((line) => /^(\d+) (\w+) ([0-9a-f]+)\t(.*)$/s.exec(line)).find((item) => item && item[4] === filePath);
  if (!entry) return { head, mode: "100644", base: null };
  if (entry[2] !== "blob" || !["100644", "100755"].includes(entry[1])) throw new Error("--path is not a regular file at HEAD of --repo.");
  let content;
  try {
    content = await git(["cat-file", "blob", entry[3]]);
  } catch {
    throw new Error("The current file could not be read from HEAD of --repo.");
  }
  return { head, mode: entry[1], base: decodeInput(content, "The current file at HEAD") };
}

const COMMIT_SUBJECT = "Propose a Kafka manifest change";

// Makes a local branch with one commit that holds the proposed bytes at the path. It uses git plumbing and
// a temporary index, so the working tree, the real index and the current branch are never touched. The ref
// is created only if the branch does not exist.
export async function createBranch({ repo, branch, filePath, proposed, id, head, mode }, options = {}) {
  const git = gitFor(repo, options);
  const now = await inspectRepo(repo, branch, filePath, options);
  if (now.head !== head) throw new Error("HEAD of --repo moved after the proposal was read. Run propose again.");
  const blob = text(await git(["hash-object", "-w", "--no-filters", "--stdin"], { input: Buffer.from(proposed, "utf8") }));
  const scratch = await mkdtemp(path.join(tmpdir(), "kafka-sre-index-"));
  try {
    const extra = { GIT_INDEX_FILE: path.join(scratch, "index") };
    await git(["read-tree", "HEAD"], { extra });
    await git(["update-index", "--add", "--cacheinfo", `${mode},${blob},${filePath}`], { extra });
    const tree = text(await git(["write-tree"], { extra }));
    const message = `${COMMIT_SUBJECT}\n\nProposal: ${id}\n`;
    const commit = text(await git(["commit-tree", tree, "-p", head, "-m", message], { extra }));
    await git(["update-ref", "-m", "propose: create branch", `refs/heads/${branch}`, commit, "0".repeat(head.length)]);
    return { repo, branch, commit };
  } finally {
    await rm(scratch, { recursive: true, force: true });
  }
}

export function bundleDirectory(outbox, id) {
  return path.join(path.resolve(outbox), "proposals", id.slice("sha256:".length, "sha256:".length + 12));
}

// A symlink at the bundle path counts as taken, whatever it points at.
export async function bundleFree(outbox, id) {
  try {
    await lstat(bundleDirectory(outbox, id));
    return false;
  } catch (error) {
    return error?.code === "ENOENT";
  }
}

async function realDirectory(dir) {
  const info = await lstat(dir);
  if (info.isSymbolicLink() || !info.isDirectory()) throw new Error("Not a real directory.");
}

// proposal.json, manifest.yaml and change.diff in <outbox>/proposals/<12 hex>/, the folder 0700 and the files 0600.
// Neither the proposals folder nor the new folder may be a symlink, so nothing is written through a link.
export async function createBundle({ outbox, id, files }) {
  const dir = bundleDirectory(outbox, id);
  await mkdir(path.dirname(dir), { recursive: true });
  await realDirectory(path.dirname(dir));
  await mkdir(dir, { mode: 0o700 });
  await realDirectory(dir);
  await chmod(dir, 0o700);
  const names = Object.keys(files);
  for (const name of names) await writeFile(path.join(dir, name), files[name], { encoding: "utf8", mode: 0o600, flag: "wx" });
  return { directory: dir, files: names };
}

// One yes or no, asked only when both ends are a terminal. Without one there is no way to ask, and the
// answer is no: a function that returns null here is a missing person, not an approval.
export function terminalConfirm({ input = process.stdin, output = process.stdout, prompt = output } = {}) {
  if (!input?.isTTY || !output?.isTTY) return null;
  return (question) => new Promise((resolve) => {
    const rl = createInterface({ input, output: prompt });
    let answered = false;
    rl.question(question, (answer) => {
      answered = true;
      rl.close();
      resolve(/^(?:y|yes)$/i.test(answer.trim()));
    });
    rl.on("close", () => {
      if (!answered) resolve(false);
    });
  });
}

// ---- the command ---------------------------------------------------------------------------------------------

async function readAll(args, options) {
  const read = options.readInput ?? readInputFile;
  const proposed = decodeInput(Buffer.from(await read(args.file, "--file"), "utf8"), "--file");
  let base = null;
  let repo = null;
  if (args.repo) {
    repo = await inspectRepo(args.repo, args.branch, args.path, options);
    base = repo.base;
  } else if (args.base) {
    base = decodeInput(Buffer.from(await read(args.base, "--base"), "utf8"), "--base");
  }
  if (base !== null && base === proposed) throw new Error("The proposed file is the same as the current file. There is nothing to propose.");
  return { proposed, base, repo };
}

function questionFor(args, id, bundle, repoWrite) {
  const parts = [];
  if (bundle) parts.push(`write the proposal files to ${bundleDirectory(args.outbox, id)}`);
  if (repoWrite) parts.push(`create the local branch ${args.branch} in ${path.resolve(args.repo)} with one commit`);
  return `Approve: ${parts.join(" and ")}? Nothing is applied or published. [y/N] `;
}

// What a run asks for, in words, for the first line.
function requestedWhat(args) {
  const parts = [];
  if (args.bundle) parts.push("the bundle folder");
  if (args.repo) parts.push("the local branch");
  return parts.join(" and ");
}

// The scorer's settings for propose --score: --option-eval-config, else option-eval.json beside
// --config, as the options command reads it. No file is the rules alone. A file that switches
// scoring off, or that is wrong, is a usage error: the flag asked for a score.
async function proposalScorer(args, options) {
  const file = args.optionEvalConfig ? path.resolve(args.optionEvalConfig) : path.join(path.dirname(path.resolve(args.config)), "option-eval.json");
  const config = await loadOptionEvalConfig(file);
  if (config.enabled === false) throw new Error('Option scoring is turned off: the option-eval config has "enabled": false.');
  return resolveOptionScorerOptions(config, options.env ?? process.env);
}

// In-force decisions for this environment and each manifest target. Nothing is
// added when the directory is missing or no row matches.
async function proposalDecisions(memoryDir, cluster, decision, environments, now) {
  if (!memoryDir) return [];
  const found = environments.find((item) => item.name === cluster) ?? null;
  const listed = Array.isArray(decision.targets) ? decision.targets : [];
  const targets = listed.length
    ? listed
    : [{ kind: "", name: "", namespace: found?.namespace || "" }];
  const seen = new Set();
  const matched = [];
  for (const target of targets) {
    const resource = target.kind && target.name ? `${target.kind}/${target.name}` : (target.name || "");
    const rows = await matchActiveDecisions(memoryDir, {
      environment: cluster,
      cluster: found?.kafka || "",
      namespace: target.namespace || found?.namespace || "",
      resource,
      now,
    });
    for (const row of rows) {
      if (seen.has(row.id)) continue;
      seen.add(row.id);
      matched.push(row);
    }
  }
  return matched;
}

// Runs the command: usage checks, the decision, the preview, the one question, the audit line, the writes.
// args: proposeArgs(flags). options: { now, verifier, env, confirm, out, err, auditDir, readInput,
// runGit, gitEnv, judgeConfig, judgeRoot, memoryDir }. Resolves to { exitCode, word, reason, decision, stdout, created, audit }.
// A usage error rejects before anything is sent or written.
export async function runProposal(args, options = {}) {
  const now = options.now instanceof Date ? options.now : new Date();
  let stdout = "";
  const out = (chunk) => {
    stdout += chunk;
    options.out?.(chunk);
  };
  const err = (chunk) => options.err?.(chunk);

  // 1. Everything that can be a usage error, before anything is sent.
  const inputs = await readAll(args, options);
  const config = await loadJson(path.resolve(args.config));
  const environments = listEnvironments(config);
  // The judge file is config/verifier.json under the root the caller names, as the launcher reads it.
  // A caller that names none gets the judge off. The root is never guessed from --config.
  const judgeConfig = options.judgeConfig ?? (options.judgeRoot ? await loadRiskJudgeConfig(path.resolve(options.judgeRoot)) : { enabled: false });
  if (args.bundle && !(await bundleFree(args.outbox, proposalId({ base: inputs.base, cluster: args.cluster, path: args.path, proposed: inputs.proposed })))) {
    throw new Error("The proposal folder already exists. Nothing was written.");
  }

  // --score adds the Risk and Solves lines. Without it the decision is asked for exactly as before.
  const optionScorer = args.score === true ? (options.optionScorer ?? await proposalScorer(args, options)) : null;

  const decision = await decideProposal({
    cluster: args.cluster,
    proposed: inputs.proposed,
    base: inputs.base,
    path: args.path,
    summary: args.summary,
    environments,
    judgeConfig,
  }, optionScorer ? { now, verifier: options.verifier, optionScorer, memoryDir: options.memoryDir } : { now, verifier: options.verifier });

  // 10. A write asked for on a verified proposal is a question for a person.
  const wantsBundle = args.bundle === true;
  const wantsBranch = Boolean(args.repo);
  let word = decision.word;
  let reason = decision.reason;
  if (decision.verified && (wantsBundle || wantsBranch)) {
    const need = `Creating ${requestedWhat(args)} needs a person at the terminal to say yes.`;
    reason = word === "allow" ? `The proposed manifest passed the verifier. ${need} The patch below is for review.` : `${reason} ${need}`;
    word = "ask";
  }
  const activeDecisions = await proposalDecisions(options.memoryDir, args.cluster, decision, environments, now);
  const preview = { decision, word, reason, ...(activeDecisions.length ? { activeDecisions } : {}) };
  if (!args.json) out(renderPreview(preview));

  // The one question, with every answer but "yes" meaning no.
  let operator = "not-asked";
  const asking = decision.verified && word === "ask" && (wantsBundle || wantsBranch);
  let notice = "";
  if (asking) {
    if (typeof options.confirm === "function") {
      const answered = await options.confirm(questionFor(args, decision.id, wantsBundle, wantsBranch));
      operator = answered === true ? "approved" : "rejected";
    } else {
      notice = "Not created: no person was at the terminal to approve it.";
    }
  } else if (decision.verified && word === "ask") {
    notice = "Not confirmed: a person must confirm the patch before it is used.";
  }
  if (operator === "rejected") notice = "Not created: the answer was not yes.";

  // The audit line comes before any write: an approval that cannot be recorded is not acted on.
  const auditDir = options.auditDir ?? resolveAuditDir({ flag: args.audit, env: options.env ?? process.env, outbox: path.resolve(args.outbox) });
  const recorded = await recordAudit(auditDir, auditFields(decision, word, operator, {
    correlationId: args.correlationId,
    incidentId: args.incidentId,
  }), now);
  if (!recorded.ok) err("audit: not written\n");

  // A scored proposal leaves one option-eval trace line and one action row, joined by the same
  // ids as the audit line, with what the person answered. A failed write changes nothing.
  if (decision.optionScore && options.memoryDir) {
    const env = options.env ?? process.env;
    await recordOptionEval({
      actionDir: options.memoryDir,
      traceDir: env?.KAFKA_SRE_TRACES === "0" ? null : options.memoryDir,
      source: "cli",
      sessionId: `cli-${now.toISOString().slice(0, 10)}`,
      environment: decision.environment.matched ? args.cluster : "",
      correlationId: args.correlationId,
      incidentId: args.incidentId,
      gateAction: word,
      optionEval: optionEvalFields({
        // The proposed manifest is read for its kind and name only, and the row keeps hashes of them.
        entries: [{
          option: {
            kind: "gitops-proposal",
            proposed: Buffer.isBuffer(inputs.proposed) ? inputs.proposed.toString("utf8") : String(inputs.proposed ?? ""),
            environment: decision.environment.matched ? args.cluster : "",
          },
          score: decision.optionScore,
          selectable: decision.optionScore.hardBlocked !== true,
        }],
        operator: operatorWord(operator),
        hashCandidates: true,
      }),
      now,
    });
  }

  const created = { operator, bundle: null, branch: null, note: null };
  let allCreated = false;
  if (operator === "approved" && !recorded.ok) {
    notice = "Not created: the approval could not be recorded in the audit log.";
  } else if (operator === "approved") {
    const notes = [];
    let failed = false;
    const final = { decision, word, reason, created };
    if (wantsBundle) {
      try {
        const json = JSON.stringify(renderJson(final, false), null, 2);
        created.bundle = await createBundle({
          outbox: args.outbox,
          id: decision.id,
          files: { "proposal.json": `${json}\n`, "manifest.yaml": decision.patch.manifest_yaml, "change.diff": decision.patch.diff },
        });
        notes.push(`Created: the proposal files are in ${created.bundle.directory}.`);
      } catch {
        failed = true;
        notes.push("Not created: the proposal folder could not be written.");
      }
    }
    if (wantsBranch) {
      try {
        created.branch = await createBranch({
          repo: path.resolve(args.repo),
          branch: args.branch,
          filePath: args.path,
          proposed: inputs.proposed,
          id: decision.id,
          head: inputs.repo.head,
          mode: inputs.repo.mode,
        }, options);
        notes.push(`Created: the local branch ${created.branch.branch} in ${created.branch.repo} holds one commit, ${created.branch.commit}. It was not published.`);
      } catch (error) {
        failed = true;
        notes.push(error?.message && /^(HEAD of --repo moved after|--branch already exists in --repo)/.test(error.message) ? `Not created: ${error.message}` : "Not created: the local branch could not be made.");
      }
    }
    notice = notes.join("\n");
    allCreated = !failed;
  }

  const exitCode = word === "allow" || (word === "ask" && operator === "approved" && allCreated) ? 0 : 1;
  created.note = notice || null;
  const final = { decision, word, reason, created };
  if (args.json) out(`${JSON.stringify(renderJson(final), null, 2)}\n`);
  else if (notice) out(`${notice}\n`);
  return { exitCode, word, reason, decision, stdout, created, audit: recorded, notice };
}
