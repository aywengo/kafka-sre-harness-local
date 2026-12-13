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
  buildOntologyDiagnosticPlan,
  buildRunbookDiagnosticPlan,
  executeDiagnosticPlan,
  formatDiagnosticReceipts,
  planFromFindingRunbooks,
  validateDiagnosticPlan,
} from "./diagnostic-plan.mjs";
import { withLoopLock } from "./lock.mjs";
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

// The flags of diagnose, checked before a file is read. parseArgs gives
// --symptom as a list, because `memory incident record` repeats it.
// Returns { cluster, selector, value, dryRun, json }.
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
  return { cluster: flags.cluster, selector: chosen[0], value: given[chosen[0]], dryRun, json };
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
    const built = await buildOntologyDiagnosticPlan({ symptom: args.value, environment, verifierOptions: options.verifierOptions ?? {} });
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
// and exited 0 with no failure class. A plan from another source names none.
export function observedCollectors(built, result) {
  if (built?.source !== "ontology") return [];
  const ran = new Set();
  for (const item of list(result?.receipts)) {
    if (item?.receipt?.return_code === 0 && !item.failureClass) ran.add(item.nodeId);
  }
  const out = [];
  for (const mapped of list(built.mappedCollectors)) {
    if (ran.has(mapped?.nodeId) && typeof mapped.collector === "string" && !out.includes(mapped.collector)) out.push(mapped.collector);
  }
  return out;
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
  if (list(view.skipped).length) {
    lines.push("", "Skipped runbook commands (not run)");
    for (const item of view.skipped) lines.push(`- ${item.reason}: ${item.command}`);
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
    receipts: list(result.receipts),
    notChecked: list(result.notChecked),
    mappedCollectors: built.mappedCollectors,
    unmappedCollectors: built.unmappedCollectors,
    observedCollectors: observedCollectors(built, result),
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
