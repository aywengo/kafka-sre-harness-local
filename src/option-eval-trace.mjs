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
// option's own fields and never from its label. Every write is fail-soft and
// bounded by a timer: a row that cannot be written changes nothing else.

import { appendAction } from "./memory.mjs";
import { appendSessionTrace, MAX_OPTION_EVAL_COUNT, optionEvalSummary, traceEnvironment } from "./memory-traces.mjs";
import { scrubText } from "./scrub.mjs";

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
const KUBE_TOOLS = new Set(["kubectl", "oc"]);
const KUBE_TWO_WORD_VERBS = new Set(["rollout", "auth", "set", "adm"]);
const KUBE_POD_VERBS = new Set(["exec", "logs", "attach", "cp", "port-forward"]);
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
  for (let index = 1; index < words.length; index += 1) {
    const word = words[index];
    if (word === "--") {
      kept.push(...words.slice(index));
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
    if (DROPPED_FLAGS.has(name)) continue;
    kept.push(word);
    if (takesNext && value !== null) kept.push(value);
  }
  const found = { namespace: flags.get("-n") ?? flags.get("--namespace") ?? "" };
  let verb = "";
  if (KUBE_TOOLS.has(tool)) {
    const rest = [...positionals];
    verb = rest.shift() ?? "";
    if (KUBE_TWO_WORD_VERBS.has(verb) && rest.length > 0) verb = `${verb} ${rest.shift()}`;
    const first = rest.shift() ?? "";
    if (KUBE_POD_VERBS.has(verb)) {
      found.kind = first.includes("/") ? first.split("/")[0] : "pod";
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
  return { text: kept.join(" "), tool, verb, target: targetOf(found) };
}

// kind, metadata.name and metadata.namespace of the first document of a manifest, read
// with line patterns: nothing is parsed as YAML and nothing else is taken.
function readManifest(text) {
  if (typeof text !== "string" || text === "") return null;
  const first = text.split(/^---\s*$/m).find((doc) => /^kind\s*:/m.test(doc)) ?? "";
  const kind = /^kind\s*:\s*["']?([A-Za-z][A-Za-z0-9]{0,62})["']?\s*$/m.exec(first)?.[1] ?? "";
  const metadata = /^metadata\s*:\s*\n((?:[ \t]+[^\n]*\n?|\s*\n)+)/m.exec(first)?.[1] ?? "";
  const indent = /^([ \t]+)\S/m.exec(metadata)?.[1] ?? "  ";
  const field = (name) => new RegExp(`^${indent}${name}\\s*:\\s*["']?([^"'\\s#]+)["']?\\s*(?:#.*)?$`, "m").exec(metadata)?.[1] ?? "";
  if (!kind) return null;
  return { kind, name: field("name"), namespace: field("namespace") };
}

// The same three fields from a unified diff: its added and unchanged lines are the new file.
function readDiff(text) {
  if (typeof text !== "string" || text === "") return null;
  const after = text.split("\n").filter((line) => /^[ +]/.test(line) && !line.startsWith("+++")).map((line) => line.slice(1)).join("\n");
  return readManifest(after);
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

// What an option proposes, as { hypothesis, target }, or null when no clean key can be
// made. It reads the option's own structured fields: an explicit hypothesis, a command, a
// GitOps manifest or diff, or a tool name with its arguments. Never its label.
function canonicalOption(option) {
  if (!plain(option)) return null;
  const explicitTarget = plain(option.target) ? targetOf(option.target) : null;
  const explicit = hypothesisText(option.hypothesis);
  const hasCommand = typeof option.command === "string" || Array.isArray(option.command);
  if (explicit) return { hypothesis: explicit, target: explicitTarget ?? (hasCommand ? readCommand(option.command)?.target ?? null : null) };
  if (hasCommand) {
    const read = readCommand(option.command);
    if (!read) return null;
    const target = explicitTarget ?? read.target;
    const whole = hypothesisText(read.text);
    if (whole) return { hypothesis: whole, target };
    // A command too long to keep is named by its tool, its verb and what it is about.
    const short = hypothesisText([read.tool, read.verb, target?.kind && target?.resource ? `${target.kind}/${target.resource}` : (target?.resource ?? "")].filter(Boolean).join(" "));
    return short && read.tool && read.verb && target?.resource ? { hypothesis: short, target } : null;
  }
  const manifest = readManifest(option.manifest) ?? readManifest(option.proposed) ?? readManifest(option.manifest_yaml) ?? readDiff(option.diff);
  if (manifest) {
    const operation = typeof option.operation === "string" && /^[a-z][a-z-]{0,31}$/.test(option.operation) ? option.operation : "apply";
    const target = explicitTarget ?? targetOf({ kind: manifest.kind, namespace: manifest.namespace, resource: manifest.name });
    const hypothesis = hypothesisText(`gitops ${operation} ${manifest.kind}${part(manifest.name) ? `/${manifest.name}` : ""}`);
    return hypothesis ? { hypothesis, target } : null;
  }
  const toolName = typeof option.toolName === "string" ? option.toolName : (typeof option.tool?.name === "string" ? option.tool.name : "");
  if (toolName && /^[A-Za-z][A-Za-z0-9_.:-]{0,119}$/.test(toolName)) {
    const given = toolArguments(option);
    const resource = [given.resource, given.name, given.topic, given.pod, given.group, given.connector].find((value) => part(value));
    const target = explicitTarget ?? targetOf({ kind: given.kind ?? (part(given.topic) ? "topic" : part(given.pod) ? "pod" : part(given.group) ? "group" : part(given.connector) ? "connector" : ""), namespace: given.namespace, resource });
    const hypothesis = hypothesisText(`tool ${toolName}`);
    return hypothesis ? { hypothesis, target } : null;
  }
  return null;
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
function candidateOf(entry) {
  const found = canonicalOption(entry.option);
  if (!found) return null;
  const risk = percent(entry.score.riskPercent);
  const solves = percent(entry.score.solvesPercent);
  if (risk === undefined || solves === undefined) return null;
  const ids = decisionIdsOf(entry.score);
  const candidate = {
    hypothesis: found.hypothesis,
    ...(found.target ? { target: found.target } : {}),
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
export function optionEvalFields({ backend, entries, chosen, operator } = {}) {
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
    const candidates = list.slice(0, MAX_OPTION_EVAL_COUNT).map((entry) => candidateOf(entry)).filter(Boolean);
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
