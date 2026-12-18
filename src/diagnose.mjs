// The diagnose command: one read-only guarded diagnostic chain for one
// environment, with no model in it. The plan comes from exactly one place: the
// collectors the verifier names for a symptom, the Check commands of a runbook,
// the runbook that matches a finding line, or a plan file. src/diagnostic-plan.mjs
// builds, checks and runs it. This module chooses the plan, prints it, and
// reports what ran.
//
// --dry-run takes no lock and runs no command. A live run holds the loop lock,
// and every step still passes the write gate and the verifier first.

import { readFile, stat } from "node:fs/promises";
import path from "node:path";
import { listEnvironments } from "./environments.mjs";
import {
  DEFAULT_DIAGNOSTIC_LIMITS,
  ONTOLOGY_COLLECTOR_COMMANDS,
  SCHEMA_COMPATIBILITY_TOOL,
  buildOntologyDiagnosticPlan,
  buildRunbookDiagnosticPlan,
  collectorAction,
  environmentScope,
  executeDiagnosticPlan,
  formatDiagnosticReceipts,
  planFromFindingRunbooks,
  receiptHash,
  validateCollectorParams,
  validateDiagnosticPlan,
  verifyCollectorReceipt,
} from "./diagnostic-plan.mjs";
import { withLoopLock } from "./lock.mjs";
import { probeSubjectCompatibility } from "./registry.mjs";
import { loadRunbooks } from "./runbooks.mjs";
import { scrubText } from "./scrub.mjs";

export const DIAGNOSE_SELECTORS = Object.freeze(["symptom", "runbook", "finding", "plan"]);

const MAX_DEPTH = 12;

function plain(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

// Every string in the value goes through the scrubber, and the shape stays, so
// the result is still JSON after a credential is taken out.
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

function bare(flags, name) {
  if (flags[name] !== undefined && flags[name] !== true) throw new Error(`--${name} takes no value.`);
  return flags[name] === true;
}

// The flags that name what a collector reads: [flag, parameter, what it takes].
const PARAMETER_FLAGS = Object.freeze([
  ["group", "group_id", "a consumer group id"],
  ["topic", "topic", "a topic name"],
  ["broker-id", "broker_id", "a broker number from 0 to 9999"],
  ["subject", "subject", "a Schema Registry subject"],
]);

function collectorParameters(flags, selector) {
  const parameters = {};
  for (const [flag, key, what] of PARAMETER_FLAGS) {
    const raw = flags[flag];
    if (raw === undefined) continue;
    if (selector !== "symptom") throw new Error(`--${flag} goes with --symptom: it is a parameter of a collector the symptom names.`);
    if (typeof raw !== "string" || raw === "") throw new Error(`--${flag} needs ${what}.`);
    let value = raw;
    if (key === "broker_id") {
      if (!/^(?:0|[1-9][0-9]{0,3})$/.test(raw)) throw new Error(`--${flag} needs ${what}.`);
      value = Number(raw);
    }
    if (!validateCollectorParams({ [key]: value }).ok) throw new Error(`--${flag} needs ${what}.`);
    parameters[key] = value;
  }
  return parameters;
}

// The flags of diagnose, checked before a file is read. parseArgs gives
// --symptom as a list, because `memory incident record` repeats it.
// Returns { cluster, selector, value, dryRun, json, parameters }. parameters
// holds only the collector parameters that were given: --group, --topic,
// --broker-id and --subject, which go with --symptom and with nothing else.
export function diagnoseArgs(flags = {}, positionals = []) {
  if (Array.isArray(positionals) && positionals.length > 0) throw new Error("diagnose takes flags only.");
  const dryRun = bare(flags, "dry-run");
  const json = bare(flags, "json");
  if (typeof flags.cluster !== "string" || flags.cluster === "") throw new Error("diagnose needs --cluster <env>.");
  const given = {};
  if (flags.symptom !== undefined) {
    const raw = flags.symptom;
    if (raw === true) throw new Error("--symptom needs a ksre:symptom id.");
    const list = Array.isArray(raw) ? raw : [raw];
    if (list.length !== 1) throw new Error("diagnose takes one --symptom.");
    if (typeof list[0] !== "string" || list[0] === "") throw new Error("--symptom needs a ksre:symptom id.");
    given.symptom = list[0];
  }
  for (const [name, what] of [["runbook", "a runbook name"], ["finding", "the finding line"], ["plan", "a plan file"]]) {
    if (flags[name] === undefined) continue;
    if (typeof flags[name] !== "string" || flags[name] === "") throw new Error(`--${name} needs ${what}.`);
    given[name] = flags[name];
  }
  const chosen = DIAGNOSE_SELECTORS.filter((name) => Object.hasOwn(given, name));
  if (chosen.length !== 1) {
    throw new Error(`diagnose needs exactly one of --symptom, --runbook, --finding and --plan${chosen.length > 1 ? `, and got ${chosen.map((name) => `--${name}`).join(" and ")}` : ""}.`);
  }
  return { cluster: flags.cluster, selector: chosen[0], value: given[chosen[0]], dryRun, json, parameters: collectorParameters(flags, chosen[0]) };
}

function noPlan(source, reason, extra = {}) {
  return {
    plan: null, planHash: null, source, reason, runbook: null, code: null, failureClass: null,
    mappedCollectors: [], unmappedCollectors: [], abstentions: [], skipped: [], ...extra,
  };
}

function list(value) {
  return Array.isArray(value) ? value : [];
}

// One shape for the four builders: { plan, planHash, source, reason, runbook,
// code, failureClass, mappedCollectors, unmappedCollectors, abstentions, skipped }.
function shaped(built, source, extra = {}) {
  const plan = plain(built?.plan) ? built.plan : null;
  return {
    plan,
    planHash: plan && typeof built.planHash === "string" ? built.planHash : null,
    source,
    reason: plan ? "" : (typeof built?.reason === "string" && built.reason ? built.reason : "No plan was built."),
    runbook: typeof built?.runbook === "string" ? built.runbook : null,
    code: typeof built?.code === "string" ? built.code : null,
    failureClass: typeof built?.failureClass === "string" ? built.failureClass : null,
    mappedCollectors: list(built?.mappedCollectors),
    unmappedCollectors: list(built?.unmappedCollectors),
    abstentions: list(built?.abstentions),
    skipped: list(built?.skipped),
    ...extra,
  };
}

async function planFromFile(file) {
  const max = DEFAULT_DIAGNOSTIC_LIMITS.maxPlanTextBytes;
  let text;
  try {
    const info = await stat(file);
    if (!info.isFile()) return noPlan("harness", "The plan file is not a regular file.");
    if (info.size > max) return noPlan("harness", `The plan file is longer than ${max} bytes.`);
    text = await readFile(file, "utf8");
  } catch {
    return noPlan("harness", "The plan file could not be read.");
  }
  let raw;
  try {
    raw = JSON.parse(text);
  } catch {
    return noPlan("harness", "The plan file is not JSON.");
  }
  const checked = validateDiagnosticPlan(raw);
  if (!checked.ok) return noPlan("harness", checked.reason, { code: checked.code, failureClass: checked.failureClass });
  return shaped(checked, "harness");
}

// Builds the plan the selector asks for. Nothing is run here: the symptom
// selector asks the loopback verifier which collectors to read, and the others
// read local files. args is what diagnoseArgs returns. options:
//   environment      the environment from config/clusters.json
//   verifierOptions  passed to the verifier client ({ baseUrl, timeoutMs })
//   runbookFolders   [{ dir, source }], the operator's own first
// Never throws for a plan that cannot be built: plan is null and reason says why.
export async function selectDiagnosePlan(args, options = {}) {
  const environment = options.environment;
  if (args.selector === "symptom") {
    const built = await buildOntologyDiagnosticPlan({ symptom: args.value, environment, parameters: args.parameters ?? {}, verifierOptions: options.verifierOptions ?? {} });
    const out = shaped(built, "ontology");
    // No plan and no pass from plan_diagnostics: say so, because "named no
    // collector" alone reads as if the verifier had answered.
    if (!out.plan && built?.contact && built.contact.verdict !== "pass" && out.unmappedCollectors.length === 0 && /named no read-only collector/.test(out.reason)) {
      out.reason = `${out.reason} plan_diagnostics answered ${typeof built.contact.verdict === "string" ? built.contact.verdict : "nothing"}.`;
    }
    return out;
  }
  if (args.selector === "plan") return planFromFile(path.resolve(args.value));
  const runbooks = await loadRunbooks(list(options.runbookFolders));
  if (args.selector === "runbook") {
    const chosen = runbooks.find((runbook) => runbook.name === args.value);
    if (!chosen) {
      const known = runbooks.map((runbook) => runbook.name).join(", ") || "(none)";
      return noPlan("runbook", `No runbook is named "${args.value}". Known runbooks: ${known}.`);
    }
    return shaped(buildRunbookDiagnosticPlan(chosen, { environment }), "runbook", { runbook: chosen.name });
  }
  return shaped(planFromFindingRunbooks(runbooks, args.value, { environment }), "runbook");
}

// The ontology collectors a run observed: each mapped collector whose node ran
// and exited 0 with no failure class, and whose receipt holds what the
// collector stands for (verifyCollectorReceipt), for this environment and the
// parameters the node was built with. Without an environment only the three
// reads that need no telemetry check can count. A plan from another source
// names none.
export function observedCollectors(built, result, environment) {
  if (built?.source !== "ontology") return [];
  const checked = plain(environment) ? environmentScope(environment) : null;
  const scope = checked?.ok ? checked : null;
  const out = [];
  for (const mapped of list(built.mappedCollectors)) {
    if (!plain(mapped) || typeof mapped.collector !== "string" || out.includes(mapped.collector)) continue;
    const held = list(result?.receipts).some((item) => item?.nodeId === mapped.nodeId
      && item?.receipt?.return_code === 0
      && !item.failureClass
      && verifyCollectorReceipt(mapped.collector, item.receipt, scope, mapped.params));
    if (held) out.push(mapped.collector);
  }
  return out;
}

export const MAX_DIAGNOSE_FILE_BYTES = 262144;

const COLLECTOR = /^ksre:collector\/[a-z0-9][a-z0-9-]{0,100}$/;

// A value from the file, for an error message: scrubbed, short, on one line.
function shown(value) {
  if (typeof value !== "string" || value === "") return "(none)";
  return `"${scrubText(value).replace(/[\u0000-\u001f\u007f]/g, " ").slice(0, 80)}"`;
}

const RECEIPT_HASH = /^sha256:[0-9a-f]{64}$/;

// The receipts of a run, each with the hash of the receipt before it. A plan
// runs as one chain, so the first has null and every other one names its
// predecessor, the same value the substitution audit keeps for that step.
function chainedReceipts(receipts) {
  let before = null;
  return list(receipts).map((item) => {
    if (!plain(item)) return item;
    const linked = { ...item, predecessor_receipt_hash: before };
    before = typeof item.receiptHash === "string" ? item.receiptHash : null;
    return linked;
  });
}

// Checks every receipt of a diagnose file, in order, and throws on the first
// one that does not hold. A receipt holds when it has the shape a run writes,
// its receiptHash is the hash of its return code, stdout and stderr worked out
// again here, and its predecessor_receipt_hash is the hash of the receipt
// before it (null for the first). The hashes carry no key and cover the return
// code and the output only, not the node id or the command. They catch a
// receipt that was edited and a chain that no longer links. They do not catch
// a file whose hashes were worked out again by whoever changed it, or a
// receipt cut out from between two receipts with the same output.
function verifyReceiptChain(receipts) {
  let before = null;
  receipts.forEach((item, index) => {
    const at = `Diagnose file receipt ${index + 1}`;
    const receipt = plain(item) ? item.receipt : null;
    if (!plain(receipt) || !Number.isInteger(receipt.return_code) || typeof receipt.stdout !== "string" || typeof receipt.stderr !== "string") {
      throw new Error(`${at} is not a receipt of a diagnose run, so the file observes nothing.`);
    }
    if (typeof item.receiptHash !== "string" || !RECEIPT_HASH.test(item.receiptHash)) {
      throw new Error(`${at} has no receiptHash, so the file observes nothing. Run diagnose again and keep its --json output.`);
    }
    if (item.receiptHash !== receiptHash(receipt)) {
      throw new Error(`${at} does not match its receiptHash: its return code or output is not what the run printed. The file observes nothing.`);
    }
    if (!Object.hasOwn(item, "predecessor_receipt_hash") || item.predecessor_receipt_hash !== before) {
      throw new Error(`${at} does not follow the receipt before it (predecessor_receipt_hash), so the file observes nothing. Run diagnose again and keep its --json output.`);
    }
    before = item.receiptHash;
  });
}

// Reads the object `diagnose --json` printed, for `triage --cite` and
// `health --cite`, and returns { cluster, namespace, source, planHash,
// observedCollectors }. The file is data from disk, so nothing in it is taken
// on its word. Its own observedCollectors list is never read: the list is
// worked out again here, and a collector counts only when all of this holds.
//   - the run was live (a --dry-run preview ran nothing) and has receipts
//   - every receipt holds: its hash is worked out again, and the chain of
//     predecessor hashes is unbroken (see verifyReceiptChain)
//   - the file is for this environment and this namespace
//   - the plan came from the ontology (the nodes of a runbook or a plan file
//     are not collectors, whatever they are called)
//   - the collector is one the harness has a read for, under its own node id
//   - a receipt of that node exited 0 with no failure class
//   - with options.environment: the receipt's command is the one this
//     environment's kube context, namespace and Kafka name give
// A run that observed nothing is a valid file with an empty list. A file that
// is missing, not a regular file, too long, not a JSON object, a preview, from
// another environment, without receipts or with a receipt that does not hold
// throws, and the message says why.
export async function readDiagnoseEvidence(file, { cluster, namespace, environment } = {}) {
  if (typeof file !== "string" || file === "") throw new Error("--diagnose-file needs a diagnose --json file.");
  if (typeof cluster !== "string" || cluster === "" || typeof namespace !== "string" || namespace === "") {
    throw new Error("The diagnose file cannot be checked without the environment and the namespace of this run.");
  }
  let info;
  try {
    info = await stat(file);
  } catch {
    throw new Error(`The diagnose file could not be read: ${file}`);
  }
  if (!info.isFile()) throw new Error(`The diagnose file is not a regular file: ${file}`);
  if (info.size > MAX_DIAGNOSE_FILE_BYTES) throw new Error(`The diagnose file is longer than ${MAX_DIAGNOSE_FILE_BYTES} bytes: ${file}`);
  let text;
  try {
    text = await readFile(file, "utf8");
  } catch {
    throw new Error(`The diagnose file could not be read: ${file}`);
  }
  // The size is checked again on what was read: the file may have grown since the stat.
  if (Buffer.byteLength(text, "utf8") > MAX_DIAGNOSE_FILE_BYTES) throw new Error(`The diagnose file is longer than ${MAX_DIAGNOSE_FILE_BYTES} bytes: ${file}`);
  let parsed;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new Error(`The diagnose file is not JSON: ${file}`);
  }
  if (!plain(parsed)) throw new Error(`The diagnose file is not a JSON object: ${file}`);
  // What the file's readers always got, as it was. The parameter scopes ride along
  // without being enumerable, so a copy, a dump or a comparison of the result is unchanged.
  const { collectorScopes, ...evidence } = verifyDiagnoseEvidence(parsed, { cluster, namespace, environment });
  return Object.defineProperty(evidence, "collectorScopes", { value: collectorScopes, enumerable: false });
}

// The same check on an object that is already in memory: what `diagnose --json`
// printed, parsed by the caller. It reads no file and runs nothing, so a caller
// that was handed the object (the dashboard's POST /api/options) uses it as it
// is. Nothing in the object is taken on its word, as for readDiagnoseEvidence.
// Returns { cluster, namespace, source, planHash, observedCollectors,
// collectorScopes }. collectorScopes holds one { collector, params } for each
// collector that counts, with the parameters its node was built with, checked
// again here: {} says the read was of the whole environment, and
// { topic: "orders" } says it was of that one topic and of no other.
export function verifyDiagnoseEvidence(parsed, { cluster, namespace, environment } = {}) {
  if (typeof cluster !== "string" || cluster === "" || typeof namespace !== "string" || namespace === "") {
    throw new Error("The diagnose file cannot be checked without the environment and the namespace of this run.");
  }
  if (!plain(parsed)) throw new Error("The diagnose evidence is not a JSON object.");
  if (parsed.dryRun === true) throw new Error("A dry-run diagnose preview ran no commands and observes no collectors.");
  if (parsed.cluster !== cluster || parsed.namespace !== namespace) {
    throw new Error(`The diagnose file is for cluster ${shown(parsed.cluster)}, namespace ${shown(parsed.namespace)}. This run reads cluster "${cluster}", namespace "${namespace}", so the file observes nothing for it.`);
  }
  if (!Array.isArray(parsed.receipts)) throw new Error("Diagnose file has no receipts.");
  if (parsed.mappedCollectors !== undefined && parsed.mappedCollectors !== null && !Array.isArray(parsed.mappedCollectors)) {
    throw new Error("Diagnose file has a mappedCollectors value that is not a list.");
  }
  verifyReceiptChain(parsed.receipts);
  const source = typeof parsed.source === "string" ? scrubText(parsed.source).slice(0, 40) : null;
  const planHash = typeof parsed.planHash === "string" && /^sha256:[0-9a-f]{64}$/.test(parsed.planHash) ? parsed.planHash : null;

  const observed = [];
  const collectorScopes = [];
  if (parsed.source === "ontology") {
    const scope = environment === undefined ? null : environmentScope({ ...(plain(environment) ? environment : {}), namespace });
    if (scope && !scope.ok) throw new Error(`The diagnose file cannot be checked against this environment: ${scope.reason}`);
    // Node id -> its receipts that exited 0 with no failure class.
    const ran = new Map();
    for (const item of parsed.receipts) {
      if (typeof item.nodeId !== "string") continue;
      if (item.receipt.return_code !== 0 || item.failureClass) continue;
      if (!ran.has(item.nodeId)) ran.set(item.nodeId, []);
      ran.get(item.nodeId).push({ literal: typeof item.literal === "string" ? item.literal : "", receipt: item.receipt });
    }
    for (const mapped of list(parsed.mappedCollectors)) {
      if (!plain(mapped) || typeof mapped.collector !== "string" || !COLLECTOR.test(mapped.collector)) continue;
      const collector = mapped.collector;
      // Only the collectors the harness has a read for, and only under the
      // node id the plan builder gives them. A file cannot pair another
      // collector with a node that succeeded.
      if (!Object.hasOwn(ONTOLOGY_COLLECTOR_COMMANDS, collector)) continue;
      if (mapped.nodeId !== collector.slice(collector.lastIndexOf("/") + 1)) continue;
      const answers = ran.get(mapped.nodeId);
      if (!answers) continue;
      // The parameters the file says the node was built with are data too:
      // they are checked, and the read they give is worked out again.
      const given = validateCollectorParams(mapped.params, ONTOLOGY_COLLECTOR_COMMANDS[collector].params);
      if (!given.ok) continue;
      const params = given.params;
      let expected = null;
      if (scope) {
        // null when a parameter the collector cannot run without is not in the file.
        const action = collectorAction(collector, scope, params);
        if (!action) continue;
        expected = action.literal;
      }
      const held = answers.some((answer) => (expected === null || answer.literal === expected || answer.literal === scrubText(expected))
        && verifyCollectorReceipt(collector, answer.receipt, scope, params));
      if (!held) continue;
      if (!observed.includes(collector)) observed.push(collector);
      collectorScopes.push({ collector, params: { ...params } });
    }
  }
  return { cluster, namespace, source, planHash, observedCollectors: observed, collectorScopes };
}

function previewOf(scoped, built, dryRun) {
  return {
    ok: Boolean(built.plan),
    dryRun,
    cluster: scoped.name,
    namespace: scoped.namespace,
    source: built.source,
    runbook: built.runbook,
    planHash: built.planHash,
    plan: built.plan,
    mappedCollectors: built.mappedCollectors,
    unmappedCollectors: built.unmappedCollectors,
    abstentions: built.abstentions,
    skipped: built.skipped,
    reason: built.reason,
  };
}

function nodeLine(node) {
  const what = node.tool ? `${node.tool.name} ${JSON.stringify(node.tool.arguments ?? {})}` : node.command;
  const when = node.after === null ? "root" : `after ${node.after} when ${JSON.stringify(node.guard)}`;
  return `- ${node.id} (${when}): ${what}`;
}

function extraLines(view) {
  const lines = [];
  if (list(view.mappedCollectors).length) {
    lines.push("", "Mapped collectors");
    for (const item of view.mappedCollectors) lines.push(`- ${item.collector} -> node ${item.nodeId}: ${item.covers}`);
  }
  if (list(view.unmappedCollectors).length) {
    lines.push("", "Unmapped collectors (no read in the harness, so not run)");
    for (const item of view.unmappedCollectors) lines.push(`- ${item}`);
  }
  if (list(view.abstentions).length) {
    lines.push("", "Abstentions");
    for (const item of view.abstentions) lines.push(`- ${item}`);
  }
  const commands = list(view.skipped).filter((item) => typeof item?.command === "string");
  if (commands.length) {
    lines.push("", "Skipped runbook commands (not run)");
    for (const item of commands) lines.push(`- ${item.reason}: ${item.command}`);
  }
  const collectors = list(view.skipped).filter((item) => typeof item?.collector === "string");
  if (collectors.length) {
    lines.push("", "Skipped collectors (not run)");
    for (const item of collectors) lines.push(`- ${item.reason}${item.parameter ? ` (${item.parameter})` : ""}: ${item.collector}`);
  }
  return lines;
}

// The preview of --dry-run, as text. It takes the object the --json form prints.
export function formatDiagnoseDryRun(preview) {
  const view = plain(preview) ? preview : {};
  const lines = [
    "Kafka SRE diagnose, dry run: no command was run and no lock was taken.",
    `cluster: ${view.cluster ?? ""}`,
    `namespace: ${view.namespace ?? ""}`,
    `source: ${view.source ?? ""}${view.runbook ? ` (runbook ${view.runbook})` : ""}`,
    `planHash: ${view.planHash ?? "none"}`,
  ];
  if (view.plan) {
    lines.push("", `Plan (${view.plan.nodes.length} read-only node${view.plan.nodes.length === 1 ? "" : "s"}, each behind the write gate and the verifier)`);
    for (const node of view.plan.nodes) lines.push(nodeLine(node));
  } else {
    lines.push("", `No plan was built: ${view.reason || "no reason was given."}`);
  }
  lines.push(...extraLines(view));
  return scrubText(lines.join("\n"));
}

// What a run with no plan prints: why, and what stays unobserved.
function formatNoPlan(view) {
  const lines = [
    `Kafka SRE diagnose: cluster ${view.cluster}, namespace ${view.namespace}, source ${view.source}.`,
    `No plan was built, so no command was run: ${view.reason || "no reason was given."}`,
    ...extraLines(view),
  ];
  return scrubText(lines.join("\n"));
}

// The structured result of a live run, before it is scrubbed for --json.
export function summarizeDiagnoseResult(scoped, built, result) {
  return {
    ok: result.ok === true,
    dryRun: false,
    cluster: scoped.name,
    namespace: scoped.namespace,
    source: built.source,
    runbook: built.runbook,
    planSource: result.planSource ?? built.source,
    stopReason: result.stopReason ?? null,
    planHash: result.planHash ?? built.planHash,
    correlationId: result.correlationId ?? null,
    failureClass: result.failureClass ?? null,
    code: result.code ?? null,
    reason: result.reason ?? "",
    substitutions: result.substitutions ?? 0,
    receipts: chainedReceipts(result.receipts),
    notChecked: list(result.notChecked),
    mappedCollectors: built.mappedCollectors,
    unmappedCollectors: built.unmappedCollectors,
    observedCollectors: observedCollectors(built, result, scoped),
    abstentions: built.abstentions,
    skipped: built.skipped,
    audit: result.audit ?? null,
  };
}

function formatLive(summary, result) {
  const lines = [
    `Kafka SRE diagnose: cluster ${summary.cluster}, namespace ${summary.namespace}, source ${summary.source}.`,
    formatDiagnosticReceipts(result),
    ...extraLines({ ...summary, mappedCollectors: [] }),
  ];
  if (summary.source === "ontology") {
    lines.push("", "Observed collectors");
    if (summary.observedCollectors.length === 0) lines.push("- None.");
    for (const item of summary.observedCollectors) lines.push(`- ${item}`);
  }
  return scrubText(lines.join("\n"));
}

function actionSummary(summary) {
  const hash = typeof summary.planHash === "string" ? ` ${summary.planHash.slice(0, 19)}` : "";
  return `${summary.source} plan${hash} ${summary.stopReason}: ${summary.receipts.length} step${summary.receipts.length === 1 ? "" : "s"}, ${summary.observedCollectors.length} collector${summary.observedCollectors.length === 1 ? "" : "s"} observed, ${summary.notChecked.length} not checked`;
}

// Runs the command. options:
//   args             what diagnoseArgs returned
//   config           the cluster file, already loaded (and clamped in a sandbox)
//   lockFile         the loop lock. Taken only for a live run that has a plan
//   runbookFolders, verifierOptions   see selectDiagnosePlan
//   auditDir, outboxDir, env, correlationId, now   passed to executeDiagnosticPlan
//   runCommand, verifyExecution       test seams of executeDiagnosticPlan
//   out              (text) => void, default process.stdout
//   remember         async ({ kind, environment, ok, summary }) => void: the action row and its trace
// Returns { exitCode, dryRun, built, result, summary }. It never sets
// process.exitCode. A busy loop lock is thrown as LoopBusyError.
export async function runDiagnose(options = {}) {
  const args = options.args;
  if (!plain(args) || !DIAGNOSE_SELECTORS.includes(args.selector)) throw new Error("diagnose needs its arguments.");
  const out = typeof options.out === "function" ? options.out : (text) => process.stdout.write(text);
  const environments = listEnvironments(options.config);
  const scoped = environments.find((environment) => environment.name === args.cluster);
  if (!scoped) {
    const known = environments.map((environment) => environment.name).join(", ") || "(none)";
    throw new Error(`Unknown environment "${args.cluster}". Known environments: ${known}.`);
  }
  const verifierOptions = plain(options.verifierOptions) ? options.verifierOptions : {};
  const built = await selectDiagnosePlan(args, { environment: scoped, verifierOptions, runbookFolders: options.runbookFolders });
  const print = (value, text) => out(args.json ? `${JSON.stringify(scrubDeep(value), null, 2)}\n` : `${text}\n`);

  if (args.dryRun || !built.plan) {
    const preview = previewOf(scoped, built, args.dryRun);
    print(preview, args.dryRun ? formatDiagnoseDryRun(preview) : formatNoPlan(preview));
    return { exitCode: built.plan ? 0 : 1, dryRun: args.dryRun, built, result: null, summary: preview };
  }

  const runtime = {
    environments,
    verifierOptions,
    auditDir: options.auditDir,
    outboxDir: options.outboxDir,
    env: options.env ?? process.env,
    source: "cli",
    planSource: built.source,
    correlationId: options.correlationId,
  };
  if (options.now instanceof Date) runtime.now = options.now;
  for (const seam of ["runCommand", "verifyExecution", "timeoutMs"]) {
    if (options[seam] !== undefined) runtime[seam] = options[seam];
  }
  // The one tool a plan of the harness calls: a GET on this environment's own
  // Schema Registry. The URL comes from config/clusters.json, never from the
  // plan, and any other tool name is refused.
  runtime.runTool = typeof options.runTool === "function"
    ? options.runTool
    : async (name, toolArguments) => {
      if (name !== SCHEMA_COMPATIBILITY_TOOL) return { return_code: 1, stdout: "", stderr: "Unsupported diagnostic tool." };
      const probed = await probeSubjectCompatibility(scoped.schemaRegistryUrl, toolArguments?.subject, {
        cluster: scoped.name,
        namespace: scoped.namespace,
        kafka: scoped.kafka,
        fetchImpl: options.fetchImpl,
        env: options.env ?? process.env,
      });
      return { return_code: probed.return_code, stdout: probed.stdout, stderr: probed.stderr };
    };
  const result = await withLoopLock(options.lockFile, "diagnose", () => executeDiagnosticPlan(built.plan, runtime), { environment: scoped.name });
  const summary = summarizeDiagnoseResult(scoped, built, result);
  if (typeof options.remember === "function") {
    try {
      await options.remember({ kind: "diagnose", environment: scoped.name, ok: summary.ok, summary: actionSummary(summary) });
    } catch {
      // Memory is a record of the run. Losing the row does not change the run.
    }
  }
  print(summary, formatLive(summary, result));
  return { exitCode: summary.ok ? 0 : 1, dryRun: false, built, result, summary };
}
