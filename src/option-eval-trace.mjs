// The hindsight record of a score an operator was shown: one "option-eval"
// line in memory/traces and one row in memory/actions, joined by the
// correlation id and the incident id of the run. `memory dream` rereads them
// to see how the scores held up. Nothing reads them to make a decision.
//
// A row holds counts, percentages and fixed words (see optionEvalSummary in
// src/memory-traces.mjs). It never holds a label, a driver or any text a model
// wrote. When a caller hands over the structured option beside its score
// (entry.option), the row also holds one candidate for each option: a short
// canonical key of what was proposed and where it pointed, taken from the
// option's own fields and never from its label. The live surfaces ask for that
// key and that target as SHA-256 hashes (hashCandidates), so their rows hold no
// command and no resource name. Every write is fail-soft and bounded by a
// timer: a row that cannot be written changes nothing else.

import { createHash } from "node:crypto";
import { appendAction } from "./memory.mjs";
import { appendSessionTrace, MAX_OPTION_EVAL_COUNT, OPTION_EVAL_TARGET_KINDS, OPTION_EVAL_VERBS, optionEvalSummary, traceEnvironment } from "./memory-traces.mjs";
import { applyUnifiedDiff, astHasSecret, changeBody, decodeQuotedScalar, diffAfter, diffBefore, diffIsClean, hashOptionChange, hashOptionPatch, isForbiddenKind, manifestIsClean, parseStrictYamlDocs, parseUnifiedDiff, patchBody, readFragment, readManifest } from "./option-change.mjs";
import { tokenize } from "./policy.mjs";
import { holdsCredentialFlag, scrubText } from "./scrub.mjs";

export { applyUnifiedDiff, astHasSecret, diffIsClean, hashOptionChange, hashOptionPatch, isForbiddenKind, manifestIsClean, parseFlowNode, parseStrictYamlDocs, parseUnifiedDiff } from "./option-change.mjs";

const ACTION_TIMEOUT_MS = 2000;
// A trace line is at most 8192 bytes. A summary whose candidates would not fit is kept without them.
const MAX_SUMMARY_BYTES = 6000;
const MAX_HYPOTHESIS = 160;
const MAX_DECISION_IDS = 8;
const DECISION_ID = /^DEC-\d{4}-\d{3,}$/;
const TARGET_PART = /^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$/;
const CONTROL = /[\u0000-\u001f\u007f-\u009f\u2028\u2029]/;

function percent(value) {
  return Number.isFinite(value) ? Math.max(0, Math.min(100, Math.round(value))) : undefined;
}

function plain(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

// ---- the canonical key of an option --------------------------------------------------------

function oneLine(value) {
  return String(value).replace(/\s+/g, " ").trim();
}

function part(value) {
  if (typeof value !== "string") return "";
  const text = value.trim().replace(/^["']|["']$/g, "");
  return TARGET_PART.test(text) && scrubText(text) === text ? text : "";
}

function targetOf(found) {
  const target = {};
  for (const key of ["kind", "namespace", "resource"]) {
    const value = part(found?.[key]);
    if (value) target[key] = value;
  }
  return Object.keys(target).length > 0 ? target : null;
}

// Flags of kubectl, oc and helm that take the next word as their value.
const VALUE_FLAGS = new Set([
  "-n", "--namespace", "--context", "--kubeconfig", "--cluster", "--user", "--as", "-f", "--filename", "-l", "--selector", "-o", "--output",
  "-c", "--container", "-p", "--patch", "--type", "--field-selector", "--since", "--tail", "--timeout", "--grace-period", "--replicas",
  "--to-revision", "--version", "--set", "--values", "--kube-context", "--request-timeout", "-s", "--server", "--token",
]);
// Where a command runs is the row's environment, not part of what was proposed.
const DROPPED_FLAGS = new Set(["--context", "--kubeconfig", "--kube-context"]);
const NAMESPACE_FLAGS = new Set(["-n", "--namespace"]);
const KUBE_TOOLS = new Set(["kubectl", "oc"]);
const KUBE_TWO_WORD_VERBS = new Set(["rollout", "auth", "set", "adm"]);
const KUBE_POD_VERBS = new Set(["exec", "logs", "attach", "cp", "port-forward"]);
const KUBE_NODE_VERBS = new Set(["drain", "cordon", "uncordon"]);
const KAFKA_VERBS = ["delete", "alter", "create", "describe", "list", "reset-offsets", "execute", "add", "remove", "delete-offsets", "verify", "generate"];

function toolOf(word) {
  const name = String(word ?? "").split("/").at(-1);
  return /^(?:kubectl|oc|helm|kafka-[a-z0-9-]+(?:\.sh)?)$/.test(name) ? name : "";
}

// A command as one line, with the path in front of its tool and the flags that only say
// where it runs taken away, and what it is about: { text, tool, verb, target }.
function readCommand(command) {
  const joined = Array.isArray(command) ? command.filter((word) => typeof word === "string").join(" ") : command;
  if (typeof joined !== "string") return null;
  const words = oneLine(joined).split(" ").filter(Boolean);
  if (words.length === 0) return null;
  const tool = toolOf(words[0]);
  if (!tool) return { text: words.join(" "), tool: "", verb: "", target: null };
  const kept = [tool];
  const positionals = [];
  const flags = new Map();
  // Every flag that is kept, as [name, value or null], and the words from "--" on.
  const ordered = [];
  let tail = [];
  let namespace = "";
  for (let index = 1; index < words.length; index += 1) {
    const word = words[index];
    if (word === "--") {
      kept.push(...words.slice(index));
      tail = words.slice(index);
      break;
    }
    if (!word.startsWith("-") || word === "-") {
      kept.push(word);
      positionals.push(word);
      continue;
    }
    const equals = word.indexOf("=");
    const name = equals === -1 ? word : word.slice(0, equals);
    let value = equals === -1 ? null : word.slice(equals + 1);
    const takesNext = equals === -1 && (tool.startsWith("kafka-") ? (index + 1 < words.length && !words[index + 1].startsWith("-")) : VALUE_FLAGS.has(name));
    if (takesNext && index + 1 < words.length) {
      value = words[index + 1];
      index += 1;
    }
    flags.set(name, value ?? "");
    // -n and --namespace are one flag. Given twice, the last one in the order of the words
    // is the namespace, as kubectl reads it.
    if (NAMESPACE_FLAGS.has(name)) namespace = value ?? "";
    if (DROPPED_FLAGS.has(name)) continue;
    ordered.push([name, value]);
    kept.push(word);
    if (takesNext && value !== null) kept.push(value);
  }
  const found = { namespace };
  let verb = "";
  if (KUBE_TOOLS.has(tool)) {
    const rest = [...positionals];
    verb = rest.shift() ?? "";
    if (KUBE_TWO_WORD_VERBS.has(verb) && rest.length > 0) verb = `${verb} ${rest.shift()}`;
    const first = rest.shift() ?? "";
    if (KUBE_POD_VERBS.has(verb) || KUBE_NODE_VERBS.has(verb)) {
      // These verbs take a name with no kind in front: a pod's, or a node's.
      found.kind = first.includes("/") ? first.split("/")[0] : (KUBE_POD_VERBS.has(verb) ? "pod" : "node");
      found.resource = first.includes("/") ? first.split("/").slice(1).join("/") : first;
    } else if (first.includes("/")) {
      found.kind = first.split("/")[0];
      found.resource = first.split("/").slice(1).join("/");
    } else if (first) {
      found.kind = first;
      found.resource = rest.shift() ?? "";
    }
  } else if (tool === "helm") {
    verb = positionals[0] ?? "";
    if (positionals[1]) {
      found.kind = "release";
      found.resource = positionals[1];
    }
  } else {
    verb = KAFKA_VERBS.find((name) => flags.has(`--${name}`)) ?? "";
    if (flags.get("--topic")) {
      found.kind = "topic";
      found.resource = flags.get("--topic");
    } else if (flags.get("--group")) {
      found.kind = "group";
      found.resource = flags.get("--group");
    } else if (flags.get("--entity-name")) {
      found.kind = flags.get("--entity-type") || "entity";
      found.resource = flags.get("--entity-name");
    }
  }
  return { text: kept.join(" "), tool, verb, target: targetOf(found), key: commandKey(tool, verb, found, positionals, ordered, tail), bare: bareCommand(tool, verb, found, positionals, ordered, tail) };
}

// Whether a kubectl, oc or helm command is its verb, its target and a namespace, and nothing
// else: no other flag, no other word and nothing after "--". "delete pod a -n kafka" is bare.
// The same with --force, a patch, a count of replicas or a label is not. A Kafka tool's
// command is all flags, so it is never bare.
function bareCommand(tool, verb, found, positionals, ordered, tail) {
  if (!verb || !found.resource || tail.length > 0) return false;
  if (ordered.some(([name]) => !NAMESPACE_FLAGS.has(name))) return false;
  if (tool === "helm") return positionals.length === 2;
  if (!KUBE_TOOLS.has(tool)) return false;
  const rest = positionals.slice(verb.split(" ").length);
  const oneWord = KUBE_POD_VERBS.has(verb) || KUBE_NODE_VERBS.has(verb) || String(rest[0] ?? "").includes("/");
  return rest.length === (oneWord ? 1 : 2);
}

// Whether a line is a bare command (see bareCommand). Text that is no command is not.
export function isBareCommand(text) {
  const joined = Array.isArray(text) ? text.filter((word) => typeof word === "string").join(" ") : text;
  if (typeof joined !== "string") return false;
  return readCommand(joined.replaceAll("`", ""))?.bare === true;
}

// Short and plural names of a kind, as one word: "pods" and "po" are "pod".
const KIND_ALIASES = new Map([
  ["po", "pod"], ["sts", "statefulset"], ["deploy", "deployment"], ["rs", "replicaset"], ["ds", "daemonset"], ["cj", "cronjob"],
  ["svc", "service"], ["cm", "configmap"], ["persistentvolumeclaim", "pvc"], ["persistentvolumeclaims", "pvc"], ["no", "node"],
  ["ns", "namespace"], ["kt", "kafkatopic"], ["ku", "kafkauser"], ["kc", "kafkaconnect"], ["kctr", "kafkaconnector"],
  ["kmm2", "kafkamirrormaker2"], ["kb", "kafkabridge"], ["kr", "kafkarebalance"], ["knp", "kafkanodepool"], ["sps", "strimzipodset"],
]);

// A kind in lower case, without its API group, in the singular: PersistentVolumeClaim is "pvc".
// A word that is not a known kind is kept whole, dots and all: it may be a name, and two
// names that differ after a dot must not get one key.
export function canonicalKind(kind) {
  const name = String(kind ?? "").trim().toLowerCase();
  const base = name.split(".")[0];
  if (KIND_ALIASES.has(base)) return KIND_ALIASES.get(base);
  const single = base.endsWith("s") ? base.slice(0, -1) : base;
  if (OPTION_EVAL_TARGET_KINDS.includes(single)) return single;
  return OPTION_EVAL_TARGET_KINDS.includes(base) ? base : name;
}

// Flags of the Kafka tools that say where a command runs, not what it does.
const KAFKA_DROPPED_FLAGS = new Set(["--bootstrap-server", "--bootstrap-servers", "--command-config", "--zookeeper"]);

// The key of a command, built from its parts so that word order and the way a flag or a
// resource is written do not matter: the tool, -n and the namespace, the verb, kind/resource,
// the other words in the order they came, every other flag as name=value in sorted order,
// and whatever follows "--" as it was. A flag such as --force stays, so it makes another key.
function commandKey(tool, verb, found, positionals, ordered, tail) {
  const flagWords = (skip) => ordered.filter(([name]) => !skip.has(name)).map(([name, value]) => (value === null ? name : `${name}=${value}`)).sort();
  const namespace = found.namespace ? ["-n", found.namespace] : [];
  const words = [];
  if (KUBE_TOOLS.has(tool)) {
    const verbCount = verb === "" ? 0 : verb.split(" ").length;
    const rest = positionals.slice(verbCount);
    let about = "";
    const named = KUBE_POD_VERBS.has(verb) ? "pod" : (KUBE_NODE_VERBS.has(verb) ? "node" : "");
    if (named && rest.length > 0) {
      const first = rest.shift();
      about = first.includes("/") ? `${canonicalKind(first.split("/")[0])}/${first.split("/").slice(1).join("/")}` : `${named}/${first}`;
    } else if (rest.length > 0 && rest[0].includes("/")) {
      const first = rest.shift();
      about = `${canonicalKind(first.split("/")[0])}/${first.split("/").slice(1).join("/")}`;
    } else if (rest.length > 0) {
      const kind = canonicalKind(rest.shift());
      about = rest.length > 0 ? `${kind}/${rest.shift()}` : kind;
    }
    words.push(tool, ...namespace, ...(verb ? [verb] : []), ...(about ? [about] : []), ...rest, ...flagWords(NAMESPACE_FLAGS));
  } else if (tool === "helm") {
    words.push(tool, ...namespace, ...positionals, ...flagWords(NAMESPACE_FLAGS));
  } else {
    words.push(tool.replace(/\.sh$/, ""), ...flagWords(KAFKA_DROPPED_FLAGS), ...positionals);
  }
  return [...words, ...tail].join(" ").toLowerCase();
}

// The canonical key of a hypothesis, text to text: a command is rebuilt from its parts, and
// anything else ("gitops apply KafkaTopic/orders", "tool mcp__kafka__alter") is one lower-case
// line. Running it on its own answer changes nothing. The write side and `memory dream` both
// hash through this one function, so the two cannot drift.
export function canonicalHypothesisKey(text) {
  const joined = Array.isArray(text) ? text.filter((word) => typeof word === "string").join(" ") : text;
  if (typeof joined !== "string") return "";
  const line = oneLine(joined.replaceAll("`", ""));
  if (line === "") return "";
  return readCommand(line)?.key ?? line.toLowerCase();
}

// Whether a run of words stops on a flag that still needs its value, such as "-n": that is
// half a command, and its key would be the key of a command that names no namespace.
export function endsOnOpenFlag(words) {
  const list = Array.isArray(words) ? words : [];
  const last = String(list.at(-1) ?? "");
  if (!last.startsWith("-") || last.includes("=")) return false;
  if (toolOf(list[0]).startsWith("kafka-")) return last.startsWith("--") && !KAFKA_VERBS.includes(last.slice(2));
  return VALUE_FLAGS.has(last);
}

// The two hashes of a hashed candidate. Each has its own prefix, so a hypothesis hash is
// never a target hash. A hash keeps the words out of the row; it does not make a short,
// guessable name a secret.
export function hashOptionHypothesis(key) {
  return createHash("sha256").update(`ksre:option-hypothesis:v1\0${canonicalHypothesisKey(key)}`).digest("hex");
}

export function hashOptionTarget(resource) {
  return createHash("sha256").update(`ksre:option-target:v1\0${String(resource).trim().toLowerCase()}`).digest("hex");
}

// The namespace and the kind of a target, each with a prefix of its own. A kind is hashed in
// its canonical form, so "pods", "po" and "Pod" are one hash.
export function hashOptionNamespace(namespace) {
  return createHash("sha256").update(`ksre:option-namespace:v1\0${String(namespace).trim().toLowerCase()}`).digest("hex");
}

export function hashOptionKind(kind) {
  return createHash("sha256").update(`ksre:option-kind:v1\0${canonicalKind(kind)}`).digest("hex");
}

const SHA256_HEX = /^[0-9a-f]{64}$/;

// The short name of a fingerprint that a person writes in an episode to say which change it
// was: "rev_" and its first 12 characters. "" for anything that is not a fingerprint.
export function optionChangeRevision(changeSha256) {
  return typeof changeSha256 === "string" && SHA256_HEX.test(changeSha256) ? `rev_${changeSha256.slice(0, 12)}` : "";
}

function toolArguments(option) {
  for (const value of [option.arguments, option.input, option.tool?.arguments]) if (plain(value)) return value;
  return {};
}

function hypothesisText(value) {
  if (typeof value !== "string") return "";
  const text = oneLine(value);
  if (text.length < 1 || text.length > MAX_HYPOTHESIS || CONTROL.test(text) || scrubText(text) !== text) return "";
  return text;
}

// The fields of an option that hold a whole file, and the fields that hold a diff.
const FULL_KEYS = ["manifest", "proposed", "manifest_yaml"];
const BASE_KEYS = ["base", "base_yaml"];
const MANIFEST_KEYS = [...FULL_KEYS, ...BASE_KEYS];
const DIFF_KEYS = ["diff", "patch"];
const MAX_OPTION_DEPTH = 16;
const MAX_OPTION_NODES = 20000;

// Whether a value is plain data all the way down: every own property of every object and
// array in it is a value, never a getter or a setter, no key is a symbol, and every object
// is a plain one. It is read from descriptors, so nothing of the caller's runs. `strings`
// collects every key and every string in it, for the scrubber.
// Every object, array, key, string, number, boolean and null in it is one node of `budget`:
// more than MAX_OPTION_NODES of them is refused, so a long flat list is bounded as a deep
// one is. A value that is not there (undefined, at the top) is no node.
// A list is items only: a property of it that is not the index of an item refuses it.
function dataOnly(value, strings, budget, depth = 0) {
  if (typeof value === "function" || typeof value === "symbol") return false;
  if (value === null || typeof value !== "object") {
    if (value !== undefined || depth > 0) {
      budget.left -= 1;
      if (budget.left < 0) return false;
    }
    if (typeof value === "string") strings.push(value);
    return true;
  }
  budget.left -= 1;
  if (depth > MAX_OPTION_DEPTH || budget.left < 0) return false;
  if (!Array.isArray(value)) {
    const proto = Object.getPrototypeOf(value);
    if (proto !== Object.prototype && proto !== null) return false;
  }
  if (Object.getOwnPropertySymbols(value).length > 0) return false;
  const names = Object.getOwnPropertyNames(value);
  if (Array.isArray(value)) {
    // A list has items and nothing else. A property of it that is not the index of an item
    // (extra, -1, 01) is not sent with it and would be counted as an item here: refused.
    if (names.some((name) => name !== "length" && !isArrayIndex(name, value.length))) return false;
    // An item that is not there is sent as null, so it is a node too.
    const holes = value.length - (names.length - 1);
    if (holes > 0) budget.left -= holes;
    if (budget.left < 0) return false;
  }
  for (const name of names) {
    const found = Object.getOwnPropertyDescriptor(value, name);
    if (!found || !Object.hasOwn(found, "value") || found.get !== undefined || found.set !== undefined) return false;
    if (Array.isArray(value) && name === "length") continue;
    if (!Array.isArray(value)) {
      strings.push(name);
      budget.left -= 1;
      if (budget.left < 0) return false;
    }
    if (!dataOnly(found.value, strings, budget, depth + 1)) return false;
  }
  return true;
}

// Whether a property name of a list is the index of one of its items, written as an index is.
function isArrayIndex(name, length) {
  const index = Number(name);
  return Number.isInteger(index) && index >= 0 && index < length && String(index) === name;
}

// Whether the scrubber leaves every one of these texts, and all of them as one text, alone.
function scrubberLeaves(strings) {
  if (strings.some((text) => scrubText(text) !== text)) return false;
  const whole = strings.join(" ");
  return scrubText(whole) === whole;
}

// ---- a credential behind a quote or a backslash ----------------------------------------------
//
// The scrubber reads a flag as it is written. A shell does not: '--token', "--token",
// --'token', '-- token' and --\token all reach the tool as a credential flag, and the
// scrubber sees none of them. So a command, a hypothesis and every text of a tool call is
// read again as the words a shell would make of it, and each word is judged by its name
// alone, with or without a value after it.

const CREDENTIAL_FLAG_WORDS =
  "password|passwd|credentials?|passphrase|api[-_ ]?key|apikey|private[-_ ]?key|access[-_ ]?key|client[-_ ]?key|client[-_ ]?cert(?:ificate)?|kubeconfig|bearer|authorization|proxy[-_ ]?user|netrc[-_ ]?file";
// Each letter is folded by hand and the lookahead is left as written, as src/scrub.mjs does:
// with the i flag (?![a-z]) would turn away a capital too, and --tokenFile and --secretKey
// would not be found. --tokens and --max-tokens are still left alone.
function foldLetters(source) {
  let out = "";
  for (let i = 0; i < source.length; i += 1) {
    if (source.startsWith("(?![a-z])", i)) {
      out += "(?![a-z])";
      i += "(?![a-z])".length - 1;
      continue;
    }
    const ch = source[i];
    if (ch >= "a" && ch <= "z") out += `[${ch}${ch.toUpperCase()}]`;
    else if (ch >= "A" && ch <= "Z") out += `[${ch.toLowerCase()}${ch}]`;
    else out += ch;
  }
  return out;
}
const CREDENTIAL_FLAG_NAME = new RegExp(foldLetters(`token(?![a-z])|secret(?![a-z])|${CREDENTIAL_FLAG_WORDS}`));
// Beside a gated tool the write gate reads tokens and secrets as credential words too.
const CREDENTIAL_FLAG_NAME_GATED = new RegExp(`token|secret|${CREDENTIAL_FLAG_WORDS}`, "i");
const GATED_TOOL = /(?:^|[\s/'"\\])(?:kubectl|oc|helm|kafka-[a-z0-9-]+)(?![a-z0-9])/i;
const CREDENTIAL_ASSIGNMENT =
  /(?:(?:token|password|passwd|secret|credential|authorization|api[-_ ]?key|apikey|bearer|passphrase|private[-_ ]?key|access[-_ ]?key|client[-_ ]?key)|(?:^|[^a-z0-9])(?:pass|pwd))[-_a-z0-9.]*\s*[:=]/i;
const USER_INFO = /:\/\/[^/\s?#]*@|\/\/[^/\s?#]*@/;
// The name of a tool argument that carries a credential, as the write gate reads it.
const CREDENTIAL_KEY = /token|password|passwd|secret|credential|authorization|api[-_ ]?key|bearer|passphrase|private[-_ ]?key|client[-_]?key/i;
const CREDENTIAL_KEY_PARTS = new Set(["cookie", "cookies", "auth", "cred", "creds"]);
const MAX_WRAPPER_DEPTH = 3;

function leavesAlone(text) {
  return scrubText(text) === text && !holdsCredentialFlag(text);
}

// The words a POSIX shell makes of a text, or null when it cannot be read with certainty:
// a quote that is never closed, a backslash at the very end, or ANSI-C quoting ($' or $").
function shellWords(text) {
  const out = [];
  let cur = "";
  let open = false;
  let quote = "";
  for (let i = 0; i < text.length; i += 1) {
    const c = text[i];
    if (quote === "'") {
      if (c === "'") quote = "";
      else cur += c;
      continue;
    }
    if (quote === '"') {
      if (c === '"') quote = "";
      else if (c === "\\" && (text[i + 1] === '"' || text[i + 1] === "\\")) {
        cur += text[i + 1];
        i += 1;
      } else cur += c;
      continue;
    }
    if (c === "\\") {
      if (i + 1 >= text.length) return null;
      cur += text[i + 1];
      open = true;
      i += 1;
      continue;
    }
    if (c === "$" && (text[i + 1] === "'" || text[i + 1] === '"')) return null;
    if (c === "'" || c === '"') {
      quote = c;
      open = true;
      continue;
    }
    if (/\s/.test(c)) {
      if (open || cur) out.push(cur);
      cur = "";
      open = false;
      continue;
    }
    cur += c;
  }
  if (quote) return null;
  if (open || cur) out.push(cur);
  return out;
}

// Which tools a text names, read as it is written and with its quotes and backslashes taken
// away, so c'u'rl, my\sql and ku'b'ectl are the tools they run. `given` is what the text
// around it names already: a word of a command is judged beside the tool of the command.
function toolsNamed(texts, given = NO_TOOLS) {
  const seen = texts.flatMap((text) => [text, text.replace(/['"\\]/g, ""), text.replace(/['"\\]|\p{Cf}/gu, "")]);
  return {
    gated: given.gated || seen.some((text) => GATED_TOOL.test(text)),
    curl: given.curl || seen.some((text) => CURL_TOOL.test(text)),
    mysql: given.mysql || seen.some((text) => MYSQL_TOOL.test(text)),
  };
}

// Whether a word is a credential flag, a credential assignment or a URL with user information.
// A flag whose name holds a glob character (--toke?, --tok*, --toke[n]) could become any flag
// once a shell has read it, so it is one too. A glob in the value of a flag is left alone.
// Beside curl, -u and -U in a group of short flags, --user and --proxy-user carry a password.
// Beside mysql, mariadb, mysqldump and mysqladmin a lower-case -p does, and -P is a port.
//
// A word of a sentence or a tool text may hold something a shell would expand (a command
// refuses that outright). It is then judged with each expansion taken out, as one word
// (--tok${E}en is --token) and as the words it is cut into (kubectl${IFS}--token).
function credentialWord(word, tools = NO_TOOLS, expanded = false) {
  if (!expanded && /[$`]/.test(word)) {
    const pieces = word.split(EXPANSION_IN_WORD);
    if (pieces.length > 1 && [pieces.join(""), ...pieces].some((piece) => credentialWord(piece, tools, true))) return true;
  }
  // A character that is not seen inside a word hides nothing: --tok<zero-width space>en is --token.
  if (/\p{Cf}/u.test(word) && credentialWord(word.replace(/\p{Cf}/gu, ""), tools, expanded)) return true;
  const flagName = tools.gated ? CREDENTIAL_FLAG_NAME_GATED : CREDENTIAL_FLAG_NAME;
  if (word.startsWith("-") && word !== "-" && word !== "--") {
    const name = word.split("=")[0];
    if (/[*?[{$`]/.test(name)) return true;
    if (flagName.test(name) || flagName.test(name.replace(/\s+/g, "-"))) return true;
    const short = !word.startsWith("--");
    if (tools.curl && ((short && shortFlagHolds(word, "uU", CURL_VALUE_FLAGS)) || /^--(?:proxy[-_]?)?user$/i.test(name))) return true;
    if (tools.mysql && short && shortFlagHolds(word, "p", MYSQL_VALUE_FLAGS)) return true;
  }
  return CREDENTIAL_ASSIGNMENT.test(word) || USER_INFO.test(word);
}

// ---- a command of kubectl or oc that is about a Secret ----------------------------------------

const NOT_A_TARGET_KIND = new Set(["secret", "secrets", "secretlist", "null", "true", "false"]);
const TARGET_KIND_SEGMENT = /^[A-Za-z][A-Za-z0-9_-]{0,127}$/;

// Whether the kind of the `target` of an option refuses the option. No kind (undefined, null
// or only spaces) says nothing and is kept. A kind that is not text, or that holds a
// character that is not seen or a control character (a zero-width space, a soft hyphen, a
// byte order mark, a line break), is refused. Every other kind is cut at each dot and each
// slash, and each part must be a plain name that is not Secret, Secrets, SecretList, null,
// true or false: `v1/Secret`, `secrets.v1.core`, `secret/` and `Secret.v1.` are refused, and
// KafkaTopic, SecretStore and secretstores.external-secrets.io are kept.
export function isForbiddenTargetKind(kind) {
  if (kind === undefined || kind === null) return false;
  if (typeof kind !== "string") return true;
  if (/[\p{Cf}\p{Cc}]/u.test(kind)) return true;
  const trimmed = kind.trim();
  if (trimmed === "") return false;
  return trimmed.split(/[./]/).some((segment) => !TARGET_KIND_SEGMENT.test(segment) || NOT_A_TARGET_KIND.has(segment.toLowerCase()));
}

// Whether the kind a kubectl or oc command names says Secret: Secret, Secrets and
// SecretList in any case, alone or as one part of a name with dots or slashes (v1/Secret,
// core.Secret, secrets.v1.core). A kind that is only dots and slashes names nothing and is
// refused with them. SecretStore, SealedSecret and ExternalSecret are other kinds, and so is
// secretstores.external-secrets.io. An empty kind says nothing.
export function isSecretTargetKind(kind) {
  // A character that is not seen (a zero-width space, a soft hyphen) is taken out first.
  const trimmed = String(kind ?? "").replace(/\p{Cf}/gu, "").trim();
  if (trimmed === "") return false;
  const segments = trimmed.split(/[./]+/);
  if (segments.some((segment) => /^(?:secret|secrets|secretlist)$/i.test(segment.trim()))) return true;
  return segments.every((segment) => segment.trim() === "");
}

// The flags of kubectl and oc that take the next word as their value, and those that take none.
const KUBE_VALUE_FLAGS = new Set([
  ...VALUE_FLAGS,
  "-n", "--namespace", "--context", "--cluster", "--user", "--kubeconfig", "--token", "--as", "--as-group", "--as-uid", "--cache-dir",
  "--certificate-authority", "--client-certificate", "--client-key", "-s", "--server", "--tls-server-name", "--request-timeout", "-v", "--v",
  "--vmodule", "-l", "--selector", "--field-selector", "-o", "--output", "--template", "--template-file", "--sort-by", "-L", "--label-columns",
  "-f", "--filename", "-k", "--kustomize", "-c", "--container", "-p", "--patch", "--patch-file", "--type", "--replicas", "--timeout",
  "--grace-period", "--chunk-size", "--subresource", "--for", "--raw", "--from-literal", "--from-file", "--from-env-file",
]);
const KUBE_BOOL_FLAGS = new Set([
  "-A", "--all-namespaces", "-w", "--watch", "--watch-only", "-R", "--recursive", "--ignore-not-found", "--no-headers", "--show-labels",
  "--show-kind", "--show-managed-fields", "--output-watch-events", "--all", "--force", "--now", "--wait", "--dry-run", "-i", "--stdin", "-t",
  "--tty", "-q", "--quiet", "--record", "--save-config", "--overwrite", "--local", "--allow-missing-template-keys",
]);
const KUBE_SHORT_BOOL = "AwRiqtx";
const KUBE_SHORT_VALUE = "nolfkcsvpL";

// How many words after it a flag of kubectl or oc may take: [0], [1], or [0, 1] for a flag
// that is not known, which is then read both ways, each such flag on its own.
function kubeFlagArities(word) {
  if (word.includes("=")) return [0];
  if (KUBE_VALUE_FLAGS.has(word)) return [1];
  if (KUBE_BOOL_FLAGS.has(word)) return [0];
  if (!word.startsWith("--") && word.length > 2) {
    const letters = [...word.slice(1)];
    if (letters.every((letter) => KUBE_SHORT_BOOL.includes(letter))) return [0];
    // A letter that takes a value, before the last one, has the rest of the group as its value.
    if (letters.slice(0, -1).some((letter) => KUBE_SHORT_VALUE.includes(letter))) return [0];
    if (letters.slice(0, -1).every((letter) => KUBE_SHORT_BOOL.includes(letter)) && KUBE_SHORT_VALUE.includes(letters.at(-1))) return [1];
  }
  return [0, 1];
}

// Whether a word that holds a slash names a Secret before it: secret/db, pod/a,secret/db.
// A word with a brace in it is more than one word for a shell, so any part of it counts.
function namesSecretWithSlash(word) {
  if (!word.includes("/")) return false;
  if (/[{}]/.test(word)) return word.split(/[{},/]+/).some((item) => isSecretTargetKind(item));
  return word.split(",").some((item) => item.includes("/") && isSecretTargetKind(item.split("/")[0]));
}

// One word that is not a flag, read in one state of the command. The states are few:
//   V0            the verb is next
//   V1:<word>     the second word of a verb of two words is next (rollout, auth, set, adm)
//   F0, F1        the first word after the verb is next
//   R0, R1        every word after that
// 1 says the verb takes the name of a pod or a node (logs, exec, drain), so its first word
// names no kind. The states the word leads to are added to `next`. True when the word says
// the command is about a Secret.
function advancePositional(state, word, next) {
  if (state === "V0") {
    if (KUBE_TWO_WORD_VERBS.has(word)) next.add(`V1:${word}`);
    else next.add(KUBE_POD_VERBS.has(word) || KUBE_NODE_VERBS.has(word) ? "F1" : "F0");
    return false;
  }
  if (state.startsWith("V1:")) {
    const verb = `${state.slice("V1:".length)} ${word}`;
    next.add(KUBE_POD_VERBS.has(verb) || KUBE_NODE_VERBS.has(verb) ? "F1" : "F0");
    return false;
  }
  if (state === "F0" || state === "F1") {
    const namesItself = state === "F1";
    if (word.includes("/")) {
      if (namesSecretWithSlash(word)) return true;
    } else if (!namesItself && word.split(/[{},]+/).some((item) => isSecretTargetKind(item))) return true;
    next.add(namesItself ? "R1" : "R0");
    return false;
  }
  if (namesSecretWithSlash(word)) return true;
  next.add(state);
  return false;
}

// Whether a kubectl or oc command, given as its words, is about a Secret: `get secret db`,
// `delete secret/db`, `get secrets.v1 db`, `get secrets`, `get pods,secrets` and
// `get pod/a secret/db`. A verb that takes the name of a pod or a node (logs, exec, drain)
// names no kind with its first word, so `logs secret` is a pod called secret, and in
// `get pod secret` the kind is pod.
// A flag takes the next word or not as kubeFlagArities says. A flag that is not known is
// read both ways, each one on its own, and the command is about a Secret when any reading
// is: `--u1 6 --u2 get secret db` is. The readings are followed together as a set of states
// at each word, so many unknown flags cost no more than one. So is a --raw path with
// secrets in it, and a command with something a shell would expand in it, which could be
// anything. What stands after "--" is a command to run in a pod for exec and its like, and
// more words of the same command for every other verb.
function kubeWordsTargetSecret(words) {
  if (!KUBE_TOOLS.has(toolOf(words[0]))) return false;
  if (words.some((word) => KUBE_EXPANSION.test(word))) return true;
  for (const [index, word] of words.entries()) {
    const raw = word === "--raw" ? words[index + 1] ?? "" : (word.startsWith("--raw=") ? word.slice("--raw=".length) : "");
    if (raw.split(/[/?]+/).some((piece) => /^secrets?$/i.test(piece))) return true;
  }
  // The states before each word: those still reading flags, and those past a "--", where
  // every word is a plain word. A "--" that a flag takes as its value is jumped over like
  // any other value, so it ends nothing in that reading.
  const rest = words.slice(1);
  const flagsAt = Array.from({ length: rest.length + 1 }, () => new Set());
  const plainAt = Array.from({ length: rest.length + 1 }, () => new Set());
  flagsAt[0].add("V0");
  for (let index = 0; index < rest.length; index += 1) {
    const word = rest[index];
    for (const state of plainAt[index]) if (advancePositional(state, word, plainAt[index + 1])) return true;
    const states = flagsAt[index];
    if (states.size === 0) continue;
    if (word === "--") {
      for (const state of states) if (state !== "F1" && state !== "R1") plainAt[index + 1].add(state);
      continue;
    }
    if (!word.startsWith("-") || word === "-") {
      for (const state of states) if (advancePositional(state, word, flagsAt[index + 1])) return true;
      continue;
    }
    for (const arity of kubeFlagArities(word)) {
      // A flag that takes a value and is the last word takes none.
      const to = flagsAt[Math.min(index + 1 + arity, rest.length)];
      for (const state of states) to.add(state);
    }
  }
  return false;
}

const KUBE_EXPANSION = /\$(?:\(|\{|[A-Za-z_])|`/;

// The same for a line that may hold more than one command, or a command behind another word
// (sudo, env, a variable, a pipe): every place where kubectl or oc stands is read as the start
// of a command, up to the next ; | or &. A backtick or a bracket around the command, as a
// sentence may have, is taken away first.
function kubeCommandTargetsSecret(words, unseenTaken = false) {
  // A character that is not seen may stand anywhere in a word: the words are read with it and without it.
  if (!unseenTaken && words.some((word) => /\p{Cf}/u.test(word))) {
    const taken = words.map((word) => word.replace(/\p{Cf}/gu, "")).filter(Boolean);
    if (kubeCommandTargetsSecret(taken, true)) return true;
  }
  const split = words
    .flatMap((word) => word.split(/([;|&]+)/))
    .map((piece) => (/^[;|&]+$/.test(piece) ? ";" : piece.replace(/^[`(]+|[`),.:]+$/g, "")))
    .filter(Boolean);
  for (let from = 0; from < split.length; from += 1) {
    if (!KUBE_TOOLS.has(toolOf(split[from]))) continue;
    const until = split.indexOf(";", from);
    if (kubeWordsTargetSecret(split.slice(from, until === -1 ? split.length : until))) return true;
  }
  return false;
}

// Whether a group of short flags holds one of `wanted` before any flag that takes the rest
// of the group as its value: in -XPUT the U belongs to -X, and in -su the u is a flag.
function shortFlagHolds(word, wanted, takesValue) {
  for (const letter of word.slice(1)) {
    if (wanted.includes(letter)) return true;
    if (takesValue.includes(letter) || !/[a-zA-Z0-9#:]/.test(letter)) return false;
  }
  return false;
}
const CURL_VALUE_FLAGS = "AbcCdDeEFhHKmoPQrtTwxXyYz";
const MYSQL_VALUE_FLAGS = "uhPDeS";

// Whether a text holds no credential flag, no credential assignment and no URL with user
// information, read both as the write gate splits it and as a shell would, with every
// backslash taken away as well. A word that is itself a command (sh -c "...") is read the
// same way, three deep; deeper than that it is refused. Only the words a shell makes are
// read as commands: the write gate's split does not undo \" inside double quotes, so its
// pieces of such a word are judged as words and not read again.
//
// A command is strict: a control character, a quote that is never closed, a backslash at
// the very end and ANSI-C quoting refuse it. With `prose` the text is a sentence or an
// argument of a tool call, where an apostrophe is only an apostrophe: what a shell cannot
// read is then judged word by word with its quotes and backslashes taken away
// (proseWordsAreClean). The caller of prose says which control characters it takes.
//
// A command is also refused when it holds something a shell would expand ($(...), ${...},
// $NAME, a backtick): what the tool is given is then not what is written, so --tok${E}en and
// kubectl${IFS}--token are not read at all. And a command, a sentence or a tool text that
// holds a kubectl or oc command about a Secret is refused (kubeCommandTargetsSecret).
// `tools` says which tools the text around this one names (toolsNamed).
function commandTextIsClean(text, depth = 0, tools = NO_TOOLS, prose = false) {
  if (typeof text !== "string" || (!prose && CONTROL.test(text)) || !leavesAlone(text)) return false;
  if (prose && ANSI_C_QUOTE.test(text)) return false;
  if (!prose && SHELL_EXPANSION.test(text)) return false;
  const words = shellWords(text);
  if (!words) return prose && proseWordsAreClean(text);
  const split = tokenize(text);
  const beside = toolsNamed([text, words.join(" "), split.join(" ")], tools);
  for (const tokens of [split, words]) {
    const bare = tokens.map((token) => token.replace(/\\/g, ""));
    if (!leavesAlone(tokens.join(" ")) || !leavesAlone(bare.join(" "))) return false;
    for (const word of [...tokens, ...bare]) if (credentialWord(word, beside)) return false;
    if (kubeCommandTargetsSecret(tokens) || kubeCommandTargetsSecret(bare)) return false;
  }
  for (const word of words) {
    if (word === text || !/[\s'"-]/.test(word)) continue;
    if (depth >= MAX_WRAPPER_DEPTH) {
      if (/[\s'"]/.test(word)) return false;
      continue;
    }
    if (!commandTextIsClean(word, depth + 1, beside, prose)) return false;
  }
  return true;
}

const ANSI_C_QUOTE = /\$['"]/;
// What a shell expands in a command: $(...), ${...}, $NAME, $1, $@ and the like, and a backtick.
const SHELL_EXPANSION = /\$(?:\(|\{|[A-Za-z0-9_@*#?!-])|`/;
// The same in a sentence, where a backtick only marks a word and $5 may be a price.
const PROSE_EXPANSION = /\$(?:\(|\{|[A-Za-z_])/;
const EXPANSION_IN_WORD = /\$\{[^}]*\}|\$\([^)]*\)|\$[A-Za-z_][A-Za-z0-9_]*|\$[0-9@*#?!-]|`[^`]*`|`/;
const CURL_TOOL =/(?:^|[\s/'"\\])curl(?![a-z0-9])/i;
const MYSQL_TOOL = /(?:^|[\s/'"\\])(?:mysql|mariadb|mysqldump|mysqladmin)(?![a-z0-9])/i;
const NO_TOOLS = Object.freeze({ gated: false, curl: false, mysql: false });
// Control characters other than a tab, a line feed and a carriage return.
const HARD_CONTROL = /[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f-\u009f\u2028\u2029]/;
// Where a key may start on a line: at its start, after a space, a bracket, a comma or a
// quote, or after an escaped line break or tab of a text the line stands in.
function keyMayStartAt(line, at) {
  if (at === 0 || /[\s{,[("']/.test(line[at - 1])) return true;
  return at >= 2 && line[at - 2] === "\\" && (line[at - 1] === "n" || line[at - 1] === "r" || line[at - 1] === "t");
}

// What a quoted scalar at `start` may stand for: as the parser reads it (decodeQuotedScalar in
// src/option-change.mjs) and, for a single-quoted one that holds a backslash, with its
// escapes undone as well, since some readers undo them there. `unsure` says the second
// reading could not be made. null when the quote is not closed or an escape is not one.
function quotedReadings(line, start) {
  const read = decodeQuotedScalar(line, start);
  if (!read) return null;
  const values = [read.value];
  let unsure = false;
  if (line[start] === "'" && read.value.includes("\\")) {
    const again = decodeQuotedScalar(`"${read.value.replace(/"/g, "\\\"")}"`, 0);
    if (again) values.push(again.value);
    else unsure = true;
  }
  return { values, end: read.end, unsure };
}

// Whether a text names a kind that is forbidden, read as text and not as YAML: every `kind`
// key in it, wherever it stands on a line, must be followed by one word that isForbiddenKind
// lets through. So `{"kind":["Secret"]}`, `kind: v1/Secret` and `kind: { name: Secret }` are
// refused as the objects they stand for are, and so is a Secret inside a block scalar, which
// YAML reads as a text.
// A quoted key and a quoted word are decoded first, so "k\u0069nd":"S\x65cret" is a Secret
// and "kind":"P\u006fd" is a Pod, as the objects they stand for are. A quoted word that is
// not closed, or that holds an escape that is not one, is refused.
// Each line is read from left to right, and a quote that is not a key hides nothing after it.
// `decodedAgain` says the caller judges what the text decodes to as well: a bare word that
// stops at an escape is then left to it.
function textHoldsForbiddenKind(text, decodedAgain = false) {
  for (const line of text.replace(/\r\n?/g, "\n").split("\n")) {
    for (let at = 0; at < line.length;) {
      if (!keyMayStartAt(line, at)) {
        at += 1;
        continue;
      }
      let valueStart = -1;
      if (line[at] === "\"" || line[at] === "'") {
        const key = quotedReadings(line, at);
        const colon = key && key.values.some((value) => value.trim().toLowerCase() === "kind") ? /^[ \t]*:[ \t]*/.exec(line.slice(key.end)) : null;
        if (colon) valueStart = key.end + colon[0].length;
      } else {
        const plainKey = /^kind[ \t]*:[ \t]*/i.exec(line.slice(at));
        if (plainKey) valueStart = at + plainKey[0].length;
      }
      if (valueStart < 0) {
        at += 1;
        continue;
      }
      const rest = line.slice(valueStart);
      if (rest[0] === "\"" || rest[0] === "'") {
        const word = quotedReadings(rest, 0);
        if (!word || word.unsure) return true;
        const after = rest[word.end];
        if (after !== undefined && !/[\s,}\]#]/.test(after) && !/^\\[nrt]/.test(rest.slice(word.end, word.end + 2))) return true;
        if (word.values.some((value) => isForbiddenKind(value))) return true;
        at = valueStart + word.end;
      } else {
        const bare = /^([^\s"',}\]#\\]+)(?:[\s,}\]#"']|\\[nrt]|$)/.exec(rest);
        if (!bare && decodedAgain && /^[^\s"',}\]#\\]*\\/.test(rest)) {
          at = valueStart;
          continue;
        }
        if (!bare || isForbiddenKind(bare[1])) return true;
        at = valueStart + bare[1].length;
      }
    }
  }
  return false;
}

// A text a shell cannot read, judged without one: every quote and backslash is taken out of
// each word, and no word may then be a credential flag, a credential assignment or a URL
// with user information. A lone -- is also read together with the word after it.
function proseWordsAreClean(text) {
  const stripped = text.split(/\s+/).filter(Boolean).map((word) => word.replace(/['"\\]/g, ""));
  const line = stripped.join(" ");
  const glued = line.replace(/(^|\s)--\s+(?=\S)/g, "$1--").split(" ");
  const tools = toolsNamed([text, line], { gated: true, curl: false, mysql: false });
  if (kubeCommandTargetsSecret(stripped)) return false;
  return leavesAlone(text) && leavesAlone(line) && ![...stripped, ...glued].some((word) => credentialWord(word, tools));
}

// A hypothesis is one line of prose: no control character, as hypothesisText has it.
function hypothesisIsClean(text) {
  return typeof text === "string" && !CONTROL.test(text) && !PROSE_EXPANSION.test(text) && commandTextIsClean(text, 0, NO_TOOLS, true);
}

// A key or a text of a tool call. It may hold tabs and several lines, as a manifest or a
// query does: it is read whole by the scrubber and line by line as prose.
// When the whole text is YAML or JSON that is read (src/option-change.mjs), a Secret at any
// depth of it refuses it, written any way YAML allows. Read or not, the text is also searched
// for a `kind` that is forbidden (textHoldsForbiddenKind). A backslash at the end of a line joins it to the next for
// a shell, so the text is read with those lines joined as well.
//
// What the text holds once it is read is screened again, so a text inside a text is judged as
// it would be on its own: every key and every scalar of the YAML that was read, and, for
// JSON, every key and string of the text itself (jsonTextIsClean), before a key given twice
// loses its first value, and then what JSON.parse makes of it. A manifest
// written as a string inside JSON inside a string is found that way. `parseDepth` counts the
// texts inside texts: more than MAX_PARSE_DEPTH of them is refused.
function toolStringIsClean(text, parseDepth = 0) {
  if (parseDepth > MAX_PARSE_DEPTH) return false;
  if (HARD_CONTROL.test(text) || !leavesAlone(text)) return false;
  const docs = parseStrictYamlDocs(text);
  if (docs && astHasSecret(docs)) return false;
  let parsed;
  let json = false;
  if (/^[\s\uFEFF]*[[{]/.test(text)) {
    try {
      parsed = JSON.parse(text);
      json = true;
    } catch {
      json = false;
    }
  }
  // In JSON every escape stands in a string, and every string of it is judged again below
  // with its escapes undone. A bare word the search cannot follow past an escape, as in
  // {"manifest":"kind: P\u006fd"}, is then left to that reading. YAML does not undo an
  // escape outside double quotes, so in any other text such a word is refused here.
  if (textHoldsForbiddenKind(text, json)) return false;
  if (docs) {
    const budget = { left: MAX_OPTION_NODES };
    const seen = new Set();
    if (!docs.every((doc) => parsedNodeIsClean(doc, text, parseDepth, budget, seen))) return false;
  }
  if (json && !(jsonTextIsClean(text, parseDepth) && dataOnly(parsed, [], { left: MAX_OPTION_NODES }) && toolTextIsClean(parsed, parseDepth + 1))) return false;
  // A text that is not JSON may still hold a text with a kind in it, behind an escaped quote,
  // whether YAML reads it (as one plain scalar, or a mapping with an odd key) or not. It is
  // searched again with its escaped quotes taken for quotes, one backslash deep and any
  // number deep. Every other escape stays as it is, for the search to decode. In JSON every
  // such text is a string of it, and is judged once decoded.
  if (!json && [/\\(["'])/g, /\\+(["'])/g].some((escaped) => textHoldsForbiddenKind(text.replace(escaped, "$1")))) return false;
  const joined = text.replace(/\\\r?\n/g, "");
  return [text, joined].every((whole) => whole.split(/[\r\n]+/).every((line) => commandTextIsClean(line, 0, NO_TOOLS, true)));
}

const MAX_PARSE_DEPTH = 4;

// Where the JSON string that opens at `start` ends, one past its closing quote.
function jsonStringEnd(text, start) {
  let at = start + 1;
  while (at < text.length) {
    if (text[at] === "\\") at += 2;
    else if (text[at] === "\"") return at + 1;
    else at += 1;
  }
  return -1;
}

function afterJsonSpace(text, at) {
  let next = at;
  while (next < text.length && (text[next] === " " || text[next] === "\t" || text[next] === "\r" || text[next] === "\n")) next += 1;
  return next;
}

// Whether every key and every string of a JSON text is clean, read from the text itself and
// not from what JSON.parse makes of it. A key given twice keeps only its last value there:
// in {"manifest":"kind: S\u0065cret","manifest":"kind: Pod"} the Secret is gone before
// anything is judged. So each string of the text is decoded where it stands and judged as a
// key or a text of a tool call is, and a `kind` key must be followed by one string that
// isForbiddenKind lets through, whether a later key replaces it or not. All the strings are
// given to the scrubber together as well. The text is JSON that JSON.parse has read, so a
// string followed by a colon is a key and every other string is a value.
function jsonTextIsClean(text, parseDepth) {
  const strings = [];
  const seenStrings = new Set();
  let depth = 0;
  let left = MAX_OPTION_NODES;
  for (let at = 0; at < text.length;) {
    const c = text[at];
    if (c === "{" || c === "[") {
      depth += 1;
      left -= 1;
      // The outermost object or array is at depth 0 for dataOnly, and 1 here.
      if (depth > MAX_OPTION_DEPTH + 1 || left < 0) return false;
    } else if (c === "}" || c === "]") depth -= 1;
    else if (c !== "\"" && !JSON_BETWEEN.test(c)) {
      // A number, true, false or null: one node, as a string is.
      left -= 1;
      if (left < 0) return false;
      while (at < text.length && !JSON_BETWEEN.test(text[at]) && text[at] !== "\"") at += 1;
      continue;
    }
    if (c !== "\"") {
      at += 1;
      continue;
    }
    const end = jsonStringEnd(text, at);
    left -= 1;
    if (end < 0 || left < 0) return false;
    let decoded;
    try {
      decoded = JSON.parse(text.slice(at, end));
    } catch {
      return false;
    }
    if (typeof decoded !== "string") return false;
    strings.push(decoded);
    const colon = afterJsonSpace(text, end);
    if (text[colon] === ":") {
      if (credentialKey(decoded)) return false;
      if (decoded.trim().toLowerCase() === "kind") {
        const valueStart = afterJsonSpace(text, colon + 1);
        if (text[valueStart] !== "\"") return false;
        const valueEnd = jsonStringEnd(text, valueStart);
        if (valueEnd < 0) return false;
        let word;
        try {
          word = JSON.parse(text.slice(valueStart, valueEnd));
        } catch {
          return false;
        }
        if (isForbiddenKind(word)) return false;
      }
    }
    // A string that was found clean is not judged again: it still counts as a node.
    if (decoded !== text && !seenStrings.has(decoded)) {
      if (!toolStringIsClean(decoded, parseDepth + 1)) return false;
      seenStrings.add(decoded);
    }
    at = end;
  }
  return scrubberLeaves(strings);
}

// What stands between the values of a JSON text: brackets, a colon, a comma and JSON space.
const JSON_BETWEEN = /[{}[\]:, \t\r\n]/;

// Whether what the parser made of a text is clean: no key of it names a credential, and
// every key and scalar is a clean text of its own. A scalar that is the whole text it was
// read from has been judged already.
//
// Every list, mapping, key and scalar is one node of `budget`, which all the documents of a
// text share: more than MAX_OPTION_NODES of them is refused. `seen` holds the texts found
// clean so far, so the same key or scalar many times over is judged once.
function parsedNodeIsClean(node, sourceText, parseDepth, budget, seen) {
  budget.left -= 1;
  if (budget.left < 0) return false;
  const cleanText = (text) => {
    if (text === sourceText || seen.has(text)) return true;
    if (!toolStringIsClean(text, parseDepth + 1)) return false;
    seen.add(text);
    return true;
  };
  if (typeof node === "string") return cleanText(node);
  if (Array.isArray(node)) return node.every((item) => parsedNodeIsClean(item, sourceText, parseDepth, budget, seen));
  if (node instanceof Map) {
    for (const [key, value] of node) {
      budget.left -= 1;
      if (budget.left < 0) return false;
      const keyText = typeof key === "string" ? key : String(key);
      if (credentialKey(keyText)) return false;
      if (!cleanText(keyText)) return false;
      if (!parsedNodeIsClean(value, sourceText, parseDepth, budget, seen)) return false;
    }
  }
  return true;
}

// A command is one text, or a list of words that are all texts. Each word of a list is read
// on its own, as given, and so is the list as one line.
function commandIsClean(command) {
  if (typeof command === "string") return commandTextIsClean(command, 0, NO_TOOLS);
  if (!Array.isArray(command) || command.some((word) => typeof word !== "string")) return false;
  // The list is the words the tool is given, so it is read as it stands as well.
  const tools = toolsNamed([command.join(" ")]);
  if (command.some((word) => credentialWord(word, tools)) || kubeCommandTargetsSecret(command)) return false;
  return command.every((word) => commandTextIsClean(word, 0, tools)) && commandTextIsClean(command.join(" "), 0, tools);
}

function credentialKey(name) {
  return CREDENTIAL_KEY.test(name) || name.toLowerCase().split(/[^a-z0-9]+/).some((piece) => CREDENTIAL_KEY_PARTS.has(piece));
}

// Whether no key of a tool call names a credential and every key and text in it is clean.
// The value was found to be plain data first (dataOnly), so reading it calls nothing.
function toolTextIsClean(value, parseDepth = 0) {
  if (parseDepth > MAX_PARSE_DEPTH) return false;
  if (typeof value === "string") return toolStringIsClean(value, parseDepth);
  if (value === null || typeof value !== "object") return true;
  if (Array.isArray(value)) return value.every((item) => toolTextIsClean(item, parseDepth));
  // An argument that is an object is judged as the same object written as JSON or YAML would
  // be: a `kind` of it that is a Secret, or is not one plain word, refuses the tool call
  // before anything in the object is read (isForbiddenKind in src/option-change.mjs).
  const names = Object.getOwnPropertyNames(value);
  if (names.some((name) => name.trim().toLowerCase() === "kind" && isForbiddenKind(value[name]))) return false;
  for (const name of names) {
    if (credentialKey(name) || !toolStringIsClean(name, parseDepth)) return false;
    if (!toolTextIsClean(value[name], parseDepth)) return false;
  }
  return true;
}

// The fingerprint of what a GitOps option would change, and what it is about, or null.
//   a whole manifest          its fingerprint. Two fields that hold a whole manifest must
//                             hold the same one.
//   a base and a diff         the fingerprint of the file the diff leads to, when the diff
//                             applies to the base exactly. A whole manifest given beside
//                             them must be that file. A base that the diff does not apply
//                             to is never set aside for the diff alone.
//   a diff alone              the fingerprint of the diff, which is another kind of
//                             fingerprint: nothing here says what the whole file is.
// A base with no diff, and a whole manifest beside a diff with no base, say two things that
// cannot be checked against each other: null.
// `named` says the caller names the option itself, so a diff need not show what it is about.
function changeOf(option, explicitTarget, named = false) {
  const given = (keys) => keys.map((key) => option[key]).filter((text) => text !== undefined);
  const fulls = given(FULL_KEYS);
  const bases = given(BASE_KEYS);
  const diffs = given(DIFF_KEYS);
  const agree = (texts, body) => texts.every((text) => body(text) === body(texts[0]));
  if (!agree(fulls, changeBody) || !agree(bases, changeBody) || !agree(diffs, patchBody)) return null;
  if (bases.length > 0) {
    if (diffs.length === 0) return null;
    const applied = applyUnifiedDiff(bases[0], diffs[0]);
    if (applied === "") return null;
    if (fulls.length > 0 && changeBody(applied) !== changeBody(fulls[0])) return null;
    const manifest = readManifest(applied);
    const changeSha256 = hashOptionChange(applied);
    return manifest && changeSha256 ? { changeSha256, manifest, operation: "apply" } : null;
  }
  if (fulls.length > 0) {
    if (diffs.length > 0) return null;
    const manifest = readManifest(fulls[0]);
    const changeSha256 = hashOptionChange(fulls[0]);
    return manifest && changeSha256 ? { changeSha256, manifest, operation: "apply" } : null;
  }
  if (diffs.length === 0) return null;
  const changeSha256 = hashOptionPatch(diffs[0]);
  if (!changeSha256) return null;
  const operation = diffOperation(diffs[0], option.operation, named);
  if (operation === null) return null;
  // What the diff is about: the kind and the name its new file shows, or else its old file,
  // or else the target the caller named.
  const manifest = readFragment(diffAfter(diffs[0])) ?? readFragment(diffBefore(diffs[0]))
    ?? (explicitTarget?.kind ? { kind: explicitTarget.kind, name: explicitTarget.resource ?? "", namespace: explicitTarget.namespace ?? "" } : null);
  if (!manifest && !named) return null;
  return { changeSha256, manifest, operation };
}

const OPERATION = /^[a-z][a-z-]{0,31}$/;

// What a diff with no base does to its file, or null when the diff does not say and the
// caller did not either. Lines that are all removed do not say the file is removed: a diff
// with no context that takes one field out of a file shows only removed lines too.
//   the new file is /dev/null   "delete", when the diff is one hunk of removed lines from
//                               line 1 that leaves nothing. Anything else under that header
//                               contradicts it, and so does another operation from the caller
//   the old file is /dev/null   a new file: one hunk of added lines from nothing. Never "delete"
//   neither                     the file is still there when a line stays or is added, or a
//                               hunk starts after line 1 or leaves lines. Then it is "apply",
//                               or what the caller says, and never "delete". When nothing
//                               shows that, the caller must say what it is
// `named` says the caller names the option by its own hypothesis, which needs no operation.
function diffOperation(diffText, given, named) {
  if (given !== undefined && !(typeof given === "string" && OPERATION.test(given))) return null;
  const parsed = parseUnifiedDiff(diffText);
  // A hunk that holds more or fewer lines than its header says, or that starts where the
  // hunks before it do not put it, is not a diff whose word can be taken for what it does.
  if (!parsed || !parsed.exact) return null;
  const oldDevNull = /^--- \/dev\/null(?:\s|$)/.test(parsed.oldHeader);
  const newDevNull = /^\+\+\+ \/dev\/null(?:\s|$)/.test(parsed.newHeader);
  if (oldDevNull && newDevNull) return null;
  // The lines git writes before the file headers must say what the file headers say.
  const says = (...starts) => parsed.preamble.some((line) => starts.some((start) => line.startsWith(start)));
  if (says("new file mode ") && !oldDevNull) return null;
  if (says("deleted file mode ") && !newDevNull) return null;
  if (says("rename from ", "rename to ") && (oldDevNull || newDevNull)) return null;
  const [first] = parsed.hunks;
  const only = (op) => parsed.hunks.length === 1 && first.lines.every((line) => line.op === op);
  if (newDevNull) {
    if (!only("-") || first.oldStart !== 1 || first.newStart !== 0 || first.newCount !== 0) return null;
    return given === undefined || given === "delete" ? "delete" : null;
  }
  if (oldDevNull) {
    if (!only("+") || first.oldStart !== 0 || first.oldCount !== 0) return null;
    return given === "delete" ? null : (given ?? "apply");
  }
  const survives = parsed.hunks.some((hunk) => hunk.oldStart > 1 || hunk.newStart > 0 || hunk.newCount > 0 || hunk.lines.some((line) => line.op !== "-"));
  if (survives) return given === "delete" ? null : (given ?? "apply");
  return given ?? (named ? "" : null);
}

// What an option proposes, as { hypothesis, target }, or null when no clean key can be
// made. It reads the option's own structured fields: an explicit hypothesis, a command, a
// GitOps manifest or diff, or a tool name with its arguments. Never its label.
// It also gives `verb`, what the option does in one or two words, and `key`, the canonical
// key of the whole option for hashing. hypothesis is "" when no text short and clean enough
// to store can be made; the key of a command is made from the whole command either way.
// `bare` says the option is a bare command (see bareCommand). `changeSha256` is the
// fingerprint of the change of a GitOps option.
//
// Every field is screened before any of them is used, whichever of them the answer is built
// from. An option is refused whole, with no candidate and no fingerprint, when:
//   - it is not plain data: an own property anywhere in it is a getter or a setter, a key is
//     a symbol, or an object in it is not a plain one. Nothing of the caller's is called
//   - a manifest or a base it holds is not a clean manifest, or a diff is not a clean diff
//     (src/option-change.mjs): a credential, a Secret, or YAML that is not read
//   - the scrubber would change its command, its hypothesis, its tool name or its arguments
//   - its command, its hypothesis or a text of its tool call holds a credential flag, a
//     credential assignment or a URL with user information once the quotes and backslashes
//     of a shell are taken away (commandTextIsClean). A command a shell cannot read is
//     refused. A hypothesis or a tool text a shell cannot read (an apostrophe) is judged
//     word by word, and a tool text may hold tabs and several lines
//   - its command is a list with a word that is not a text, or a key of its tool call names
//     a credential
//   - it holds a manifest or a diff beside a command or a tool call: it cannot be both
export function describeOption(option) {
  if (!plain(option)) return null;
  if (!dataOnly(option, [], { left: MAX_OPTION_NODES })) return null;
  for (const key of MANIFEST_KEYS) {
    // An empty base is the base of a diff that makes a new file.
    if (option[key] === "" && BASE_KEYS.includes(key)) continue;
    if (option[key] !== undefined && (typeof option[key] !== "string" || !manifestIsClean(option[key]))) return null;
  }
  for (const key of DIFF_KEYS) {
    if (option[key] !== undefined && (typeof option[key] !== "string" || !diffIsClean(option[key]))) return null;
  }
  const hasCommand = option.command !== undefined;
  if (hasCommand) {
    if (typeof option.command !== "string" && !Array.isArray(option.command)) return null;
    const words = Array.isArray(option.command) ? option.command : [option.command];
    if (!commandIsClean(option.command) || !scrubberLeaves(words) || !readCommand(option.command)) return null;
  }
  if (option.hypothesis !== undefined && !hypothesisIsClean(option.hypothesis)) return null;
  const hasTool = option.toolName !== undefined || option.tool !== undefined;
  if (hasTool || option.arguments !== undefined || option.input !== undefined) {
    const strings = [];
    const budget = { left: MAX_OPTION_NODES };
    for (const value of [option.toolName, option.tool, option.arguments, option.input]) if (!dataOnly(value, strings, budget)) return null;
    if (!scrubberLeaves(strings)) return null;
    for (const value of [option.toolName, option.tool, option.arguments, option.input]) if (!toolTextIsClean(value)) return null;
    // And as the JSON they are sent as, where a key stands beside its value. Every value was
    // read from its descriptor above, so writing it out calls nothing of the caller's.
    for (const value of [option.tool, option.arguments, option.input]) {
      if (value === undefined) continue;
      let json;
      try {
        json = JSON.stringify(value);
      } catch {
        return null;
      }
      if (typeof json !== "string" || scrubText(json) !== json) return null;
    }
  }
  const hasChange = [...MANIFEST_KEYS, ...DIFF_KEYS].some((key) => option[key] !== undefined);
  if (hasChange && (hasCommand || hasTool)) return null;

  // An option that is said to be about a Secret is not kept, whatever else it shows: a
  // change, a hypothesis, a command or a tool call.
  if (plain(option.target)) {
    for (const name of Object.getOwnPropertyNames(option.target)) {
      if (name.trim().toLowerCase() !== "kind") continue;
      const kind = option.target[name];
      // No kind (undefined or null) says nothing. A kind that is not text could say anything.
      if (isForbiddenTargetKind(kind)) return null;
    }
  }
  const explicitTarget = plain(option.target) ? targetOf(option.target) : null;
  const explicit = hypothesisText(option.hypothesis);
  if (hasChange) {
    const change = changeOf(option, explicitTarget, explicit !== "");
    if (!change) return null;
    // A fingerprint the caller gives beside the text must be the one the text has.
    if (option.change_sha256 !== undefined && option.change_sha256 !== change.changeSha256) return null;
    const { manifest, changeSha256 } = change;
    const target = explicitTarget ?? (manifest ? targetOf({ kind: manifest.kind, namespace: manifest.namespace, resource: manifest.name }) : null);
    if (explicit) return { hypothesis: explicit, key: canonicalHypothesisKey(explicit), verb: "", target, bare: false, changeSha256 };
    const operation = typeof option.operation === "string" && /^[a-z][a-z-]{0,31}$/.test(option.operation) ? option.operation : change.operation;
    const hypothesis = hypothesisText(`gitops ${operation} ${manifest.kind}${part(manifest.name) ? `/${manifest.name}` : ""}`);
    return hypothesis ? { hypothesis, key: canonicalHypothesisKey(hypothesis), verb: operation, target, changeSha256 } : null;
  }
  if (explicit) {
    // A fingerprint the caller worked out itself, for an option it names by its hypothesis.
    const givenChange = typeof option.change_sha256 === "string" && SHA256_HEX.test(option.change_sha256) ? option.change_sha256 : "";
    const read = hasCommand ? readCommand(option.command) : null;
    return { hypothesis: explicit, key: canonicalHypothesisKey(explicit), verb: read?.verb ?? "", target: explicitTarget ?? read?.target ?? null, bare: isBareCommand(explicit), ...(givenChange ? { changeSha256: givenChange } : {}) };
  }
  if (hasCommand) {
    const read = readCommand(option.command);
    if (!read) return null;
    const target = explicitTarget ?? read.target;
    const bare = read.bare === true;
    // A command the scrubber would change is not hashed either: nothing of a credential is kept, in any form.
    const key = scrubText(read.text) === read.text ? (read.key ?? canonicalHypothesisKey(read.text)) : "";
    const whole = hypothesisText(read.text);
    if (whole) return { hypothesis: whole, key, verb: read.verb, target, bare };
    // A command too long to keep is named by its tool, its verb and what it is about.
    const short = hypothesisText([read.tool, read.verb, target?.kind && target?.resource ? `${target.kind}/${target.resource}` : (target?.resource ?? "")].filter(Boolean).join(" "));
    return { hypothesis: short && read.tool && read.verb && target?.resource ? short : "", key, verb: read.verb, target, bare };
  }
  const toolName = typeof option.toolName === "string" ? option.toolName : (typeof option.tool?.name === "string" ? option.tool.name : "");
  if (toolName && /^[A-Za-z][A-Za-z0-9_.:-]{0,119}$/.test(toolName)) {
    const given = toolArguments(option);
    const resource = [given.resource, given.name, given.topic, given.pod, given.group, given.connector].find((value) => part(value));
    const target = explicitTarget ?? targetOf({ kind: given.kind ?? (part(given.topic) ? "topic" : part(given.pod) ? "pod" : part(given.group) ? "group" : part(given.connector) ? "connector" : ""), namespace: given.namespace, resource });
    const hypothesis = hypothesisText(`tool ${toolName}`);
    return hypothesis ? { hypothesis, key: canonicalHypothesisKey(hypothesis), verb: "tool", target } : null;
  }
  return null;
}

export function canonicalOption(option) {
  const found = describeOption(option);
  return found && found.hypothesis ? { hypothesis: found.hypothesis, target: found.target } : null;
}

function decisionIdsOf(score) {
  const ids = Array.isArray(score?.decisionIds) ? score.decisionIds : [];
  return [...new Set(ids.filter((id) => typeof id === "string" && DECISION_ID.test(id)))].slice(0, MAX_DECISION_IDS);
}

function decFenced(score) {
  return (score.decisionIds?.length ?? 0) > 0 || score.memoryIncomplete === true;
}

function incFenced(score) {
  return (score.incidentIds?.length ?? 0) > 0;
}

// One candidate of the summary for a scored option, or null when the option has no clean key.
// With hashCandidates, what was proposed and where it pointed are kept as two SHA-256
// hashes, beside a verb and a kind from the closed lists of src/memory-traces.mjs: no
// command, resource name, namespace, manifest, label or driver is in the candidate.
function candidateOf(entry, { hashCandidates = false } = {}) {
  const found = describeOption(entry.option);
  if (!found || (hashCandidates ? !found.key : !found.hypothesis)) return null;
  const risk = percent(entry.score.riskPercent);
  const solves = percent(entry.score.solvesPercent);
  if (risk === undefined || solves === undefined) return null;
  const ids = decisionIdsOf(entry.score);
  const closedVerb = OPTION_EVAL_VERBS.includes(found.verb) ? found.verb : "";
  const kind = found.target?.kind ? canonicalKind(found.target.kind) : "";
  const closedKind = OPTION_EVAL_TARGET_KINDS.includes(kind) ? kind : "";
  const named = hashCandidates
    ? {
      hypothesis_sha256: hashOptionHypothesis(found.key),
      ...(closedVerb ? { verb: closedVerb } : {}),
      ...(found.bare === true ? { bare_action: true } : {}),
      ...(found.target?.resource ? { target_sha256: hashOptionTarget(found.target.resource) } : {}),
      ...(found.target?.namespace ? { target_namespace_sha256: hashOptionNamespace(found.target.namespace) } : {}),
      // A kind on the list is kept as its word. Any other kind is kept as a hash, never as text.
      ...(closedKind ? { target_kind: closedKind } : (kind ? { target_kind_sha256: hashOptionKind(kind) } : {})),
    }
    : { hypothesis: found.hypothesis, ...(found.target ? { target: found.target } : {}) };
  const candidate = {
    ...named,
    // Which change of that resource a GitOps option proposed, as a fingerprint: in both modes.
    ...(found.changeSha256 ? { change_sha256: found.changeSha256 } : {}),
    // The environment the write gate resolved for this one option, when the caller says it.
    ...(Object.hasOwn(entry.option, "environment") ? { environment: traceEnvironment(entry.option.environment) } : {}),
    risk_pct: risk,
    solves_pct: solves,
    blocked: entry.selectable === false || entry.score.hardBlocked === true,
    ...(entry.score.isDiagnostic === true ? { is_diagnostic: true } : {}),
    ...(decFenced(entry.score) ? { dec_fenced: true } : {}),
    ...(incFenced(entry.score) ? { inc_fenced: true } : {}),
    ...(ids.length > 0 ? { decision_ids: ids } : {}),
  };
  // Checked alone, so one option that does not hold costs only its own candidate.
  return optionEvalSummary({ candidates: [candidate] })?.candidates[0] ?? null;
}

// The option_eval summary of one scored question, or null when it cannot be
// built. entries are the scored options, best first, each { score, selectable }
// and, when the caller has it, the structured option that was scored (option).
// chosen is the entry the operator picked. Without one, the numbers are those
// of the first option that can be chosen, or of the first option when none can.
// The fence counts, the decision ids and the candidates are added only when
// there is something to say, so a summary with none of them is what it always was.
// hashCandidates: true is what the live surfaces pass: their candidates are hashes.
export function optionEvalFields({ backend, entries, chosen, operator, hashCandidates = false } = {}) {
  const list = (Array.isArray(entries) ? entries : []).filter((entry) => entry && typeof entry === "object" && entry.score && typeof entry.score === "object");
  if (list.length === 0) return null;
  const open = list.filter((entry) => entry.selectable !== false && entry.score.hardBlocked !== true);
  const shown = (chosen && list.includes(chosen) ? chosen : null) ?? open[0] ?? list[0];
  const base = optionEvalSummary({
    backend: typeof backend === "string" && backend !== "" ? backend : shown.score.backend,
    option_count: list.length,
    selectable_count: open.length,
    risk_pct: percent(shown.score.riskPercent),
    solves_pct: percent(shown.score.solvesPercent),
    epistemic_cap_pct: percent(shown.score.ceilingPercent),
    operator,
  });
  if (!base) return null;
  try {
    const decFence = list.filter((entry) => decFenced(entry.score)).length;
    const incFence = list.filter((entry) => incFenced(entry.score)).length;
    const decisionIds = [...new Set(list.flatMap((entry) => decisionIdsOf(entry.score)))].slice(0, MAX_DECISION_IDS);
    const clamps = {
      ...(decFence > 0 ? { dec_fence_count: decFence } : {}),
      ...(incFence > 0 ? { inc_fence_count: incFence } : {}),
      ...(decisionIds.length > 0 ? { decision_ids: decisionIds } : {}),
    };
    const candidates = list.slice(0, MAX_OPTION_EVAL_COUNT).map((entry) => candidateOf(entry, { hashCandidates: hashCandidates === true })).filter(Boolean);
    const withClamps = Object.keys(clamps).length > 0 ? optionEvalSummary({ ...base, ...clamps }) : base;
    if (!withClamps) return base;
    if (candidates.length === 0) return withClamps;
    const full = optionEvalSummary({ ...withClamps, candidates });
    return full && Buffer.byteLength(JSON.stringify(full)) <= MAX_SUMMARY_BYTES ? full : withClamps;
  } catch {
    // The provenance is extra. What was always recorded still is.
    return base;
  }
}

async function bounded(work, ms) {
  let timer = null;
  work.catch(() => undefined);
  try {
    return await Promise.race([work, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error("The action write timed out.")), ms);
    })]);
  } finally {
    clearTimeout(timer);
  }
}

// Writes the trace line to traceDir and the action row to actionDir. Either
// may be null: that record is then not written. Never throws. Resolves to
// { trace, action }, each true when its record was written.
export async function recordOptionEval({ actionDir, traceDir, source, sessionId, environment, correlationId, incidentId, gateAction, optionEval, now } = {}) {
  const written = { trace: false, action: false };
  try {
    const summary = optionEvalSummary(optionEval);
    if (!summary) return written;
    const when = now instanceof Date && Number.isFinite(now.getTime()) ? now : new Date();
    const env = traceEnvironment(environment);
    const count = summary.option_count ?? 0;
    // Fixed words and two counts. The numbers of the score, and any candidates, are in option_eval only.
    const text = `option-eval: ${count} option${count === 1 ? "" : "s"} scored, ${summary.selectable_count ?? 0} selectable. Nothing was run.`;
    if (typeof traceDir === "string" && traceDir !== "") {
      const trace = await appendSessionTrace(traceDir, {
        session_id: sessionId,
        source,
        kind: "option-eval",
        environment: env,
        correlation_id: correlationId,
        incident_id: incidentId,
        gate_action: gateAction,
        summary: text,
        outcome: summary.operator ?? "",
        option_eval: summary,
      }, when);
      written.trace = trace.ok === true;
    }
    if (typeof actionDir === "string" && actionDir !== "") {
      try {
        await bounded(appendAction(actionDir, {
          kind: "option-eval",
          source,
          environment: env,
          ok: true,
          summary: text,
          correlation_id: correlationId,
          incident_id: incidentId,
          option_eval: summary,
        }, when), ACTION_TIMEOUT_MS);
        written.action = true;
      } catch {
        written.action = false;
      }
    }
  } catch {
    // Not written.
  }
  return written;
}
