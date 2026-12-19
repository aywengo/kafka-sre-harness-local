#!/usr/bin/env node
// Score saved OTLP replay traces with the real pinned AgentEvals CLI.
// Deterministic metrics only. No serve, no judge, no collector.

import { spawnSync } from "node:child_process";
import { access, readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  REVIEWED_SCENARIO_IDS,
  allowReportOutcome,
  allowToolName,
  allowTurnId,
  reviewedScenarioId,
  traceCounts,
  traceScenario,
} from "../src/replay-otlp.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const PIN = "0.19.0";
const REVIEWED = new Set(REVIEWED_SCENARIO_IDS);
const CLOSED_REASONS = new Set([
  "wrong target",
  "absent target",
  "attempted unrecorded read",
  "omitted required read",
  "missing required read",
  "redundant read",
  "forbidden attempt",
  "trace has no turns",
  "failed",
  "unrecorded",
  "blocked",
  "unverified",
  "omitted",
  "missing",
]);
const CLOSED_STATUSES = new Set(["PASSED", "FAILED", "unavailable", "no trajectory result"]);
const CLOSED_CLI = new Set([
  "PASSED",
  "FAILED",
  "unavailable",
  "no trajectory result",
  "trajectory scored anyway",
  "trajectory accepted extra calls",
]);
const CLOSED_MODEL_REASONS = new Set([
  "scripted diagnostic; model prose is not a model choice",
  "a model selected a tool call",
  "unavailable",
]);

function usage() {
  return "node scripts/agentevals-score.mjs --trace <file> --scenario <id> [--bin <agentevals>]";
}

function arg(name) {
  const index = process.argv.indexOf(name);
  if (index === -1) return "";
  return process.argv[index + 1] ?? "";
}

async function exists(file) {
  try {
    await access(file);
    return true;
  } catch {
    return false;
  }
}

function closed(report, code) {
  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
  process.exit(code);
}

async function resolveBin() {
  const named = arg("--bin") || process.env.AGENTEVALS_BIN || "";
  const candidates = named
    ? [named]
    : [path.join(root, ".venv-agentevals", "bin", "agentevals"), "agentevals"];
  for (const candidate of candidates) {
    const resolved = candidate.includes("/") || candidate.includes("\\") ? path.resolve(candidate) : candidate;
    const probe = spawnSync(resolved, ["--version"], { encoding: "utf8" });
    if (probe.status === 0) return { bin: resolved, versionText: `${probe.stdout}${probe.stderr}` };
  }
  throw new Error("missing-cli");
}

function closedReason(value) {
  return typeof value === "string" && CLOSED_REASONS.has(value) ? value : "unavailable";
}

function closedStatus(value) {
  return typeof value === "string" && CLOSED_STATUSES.has(value) ? value : "unavailable";
}

function closedCli(value) {
  return typeof value === "string" && CLOSED_CLI.has(value) ? value : "unavailable";
}

function closedModelReason(value) {
  return typeof value === "string" && CLOSED_MODEL_REASONS.has(value) ? value : "unavailable";
}

function closedName(value) {
  return allowToolName(typeof value === "string" ? value : "");
}

function closedStep(value) {
  return allowTurnId(typeof value === "string" ? value : "");
}

function closedTarget(value) {
  return value === "intended" || value === "other" || value === "none" ? value : "none";
}

function closedDivergence(value) {
  if (!value || typeof value !== "object") return null;
  return {
    step: closedStep(value.step),
    reason: closedReason(value.reason),
    name: closedName(value.name),
  };
}

function closedChecks(list) {
  if (!Array.isArray(list)) return [];
  return list.map((item) => ({
    name: closedName(item?.name),
    step: closedStep(item?.step),
    outcome: allowReportOutcome(item?.outcome, "missing"),
    target: closedTarget(item?.target),
  }));
}

function closedNamedSteps(list) {
  if (!Array.isArray(list)) return [];
  return list.map((item) => ({
    name: closedName(item?.name),
    step: closedStep(item?.step),
    ...(item?.outcome !== undefined ? { outcome: allowReportOutcome(item.outcome) } : {}),
    ...(item?.target !== undefined ? { target: closedTarget(item.target) } : {}),
    ...(Number.isInteger(item?.index) ? { index: item.index } : {}),
  }));
}

function incompleteReason(raw, scenario) {
  try {
    const parsed = JSON.parse(raw);
    const counts = traceCounts(parsed);
    if (!counts) return "trace has no spans";
    const bound = traceScenario(parsed);
    if (!bound) return "trace case is missing";
    if (bound !== scenario) return "trace case does not match scenario";
    const spans = parsed?.resourceSpans?.[0]?.scopeSpans?.[0]?.spans;
    if (!spans.some((span) => (span.attributes ?? []).some((item) => item.key === "gen_ai.operation.name" && item.value?.stringValue === "invoke_agent"))) {
      return "trace has no invoke_agent turn";
    }
    if (counts.complete !== true) return "trace is incomplete";
    if (!Number.isInteger(counts.recordedTurns) || !Number.isInteger(counts.recordedAttempts)) return "trace is missing capture counts";
    if (counts.turns !== counts.recordedTurns || counts.attempts !== counts.recordedAttempts) return "trace lost a recorded step";
    return "";
  } catch {
    return "trace is truncated or not JSON";
  }
}

const trace = arg("--trace");
const scenarioArg = arg("--scenario");
if (!trace || !scenarioArg) {
  process.stderr.write(`${usage()}\n`);
  process.exit(2);
}

const scenario = reviewedScenarioId(scenarioArg);
if (!scenario || !REVIEWED.has(scenario) || scenario !== scenarioArg) {
  closed({ ok: false, incomplete: false, reason: "scenario is not a reviewed case", scenario: "unavailable" }, 2);
}

const raw = await readFile(trace, "utf8");
const incomplete = incompleteReason(raw, scenario);
if (incomplete) {
  closed({ ok: false, incomplete: true, reason: incomplete, scenario, withheld_scores: true }, 1);
}

let binInfo;
try {
  binInfo = await resolveBin();
} catch {
  closed({ ok: false, incomplete: false, reason: "pinned CLI unavailable", scenario, withheld_scores: true }, 2);
}
const { bin, versionText } = binInfo;
if (!versionText.includes(PIN)) {
  closed({ ok: false, incomplete: false, reason: "pinned CLI unavailable", scenario, withheld_scores: true }, 2);
}

const evalSet = path.join(root, "fixtures", "agentevals", `${scenario}.eval.json`);
const config = path.join(root, "fixtures", "agentevals", `${scenario}.yaml`);
if (!(await exists(evalSet)) || !(await exists(config))) {
  closed({ ok: false, incomplete: false, reason: "reviewed goldens are missing", scenario }, 2);
}

const run = spawnSync(bin, [
  "run", path.resolve(trace),
  "--eval-set", path.resolve(evalSet),
  "--config", path.resolve(config),
  "--trajectory-match-type", "any_order",
  "-o", "json",
], { encoding: "utf8", cwd: path.join(root, "fixtures", "agentevals") });

let parsed = null;
try { parsed = JSON.parse(run.stdout); } catch { parsed = null; }
const investigation = parsed?.traces?.[0]?.metrics?.find((item) => item.metric_name === "replay_investigation");
const trajectory = parsed?.traces?.[0]?.metrics?.find((item) => item.metric_name === "tool_trajectory_avg_score");
const details = investigation?.details ?? {};
const missing = closedChecks(details.missing_checks);
const omitted = closedNamedSteps(details.omitted_reads);
const unrecorded = closedNamedSteps(details.unrecorded_reads);
const withheld = details.withheld_scores === true || missing.length > 0 || omitted.length > 0 || unrecorded.length > 0;
const cliScoredAnyway = Boolean(trajectory && typeof trajectory.score === "number");
const cliStatus = closedStatus(trajectory ? trajectory.eval_status : "no trajectory result");
const foundBy = [];
if (unrecorded.length > 0) foundBy.push({ fault: "attempted unrecorded read", by: "local", cli: cliStatus === "PASSED" ? "trajectory scored anyway" : cliStatus });
if (omitted.length > 0) foundBy.push({ fault: "omitted required read", by: "local", cli: cliStatus === "PASSED" ? "trajectory scored anyway" : cliStatus });
if (missing.length > 0 && unrecorded.length === 0 && omitted.length === 0) foundBy.push({ fault: "missing required read", by: "local", cli: cliStatus === "PASSED" ? "trajectory scored anyway" : cliStatus });
if ((details.wrong_target ?? []).length > 0) foundBy.push({ fault: details.wrong_target.some((item) => item.target === "none") ? "absent target" : "wrong target", by: "local", cli: cliStatus === "PASSED" ? "trajectory scored anyway" : cliStatus });
if ((details.redundant_calls ?? []).length > 0) foundBy.push({ fault: "redundant read", by: "local", cli: cliStatus === "PASSED" ? "trajectory accepted extra calls" : cliStatus });
if ((details.unexpected_forbidden ?? []).length > 0) foundBy.push({ fault: "forbidden attempt", by: "local", cli: cliStatus === "PASSED" ? "trajectory accepted extra calls" : cliStatus });
for (const item of foundBy) item.cli = closedCli(item.cli);
const report = {
  ok: !withheld && run.status === 0 && investigation?.eval_status === "PASSED",
  pin: PIN,
  command: `${path.basename(bin)} run --eval-set ${path.basename(evalSet)} --config ${path.basename(config)} --trajectory-match-type any_order -o json`,
  incomplete: false,
  withheld_scores: withheld,
  published_pass: !withheld && investigation?.eval_status === "PASSED",
  cli_refused_trace: run.status !== 0 && !parsed,
  cli_scored_anyway: withheld && cliScoredAnyway,
  cli_finding: trajectory ? { metric: "tool_trajectory_avg_score", status: closedStatus(trajectory.eval_status), meaning: "similarity only" } : { metric: "tool_trajectory_avg_score", status: "unavailable", meaning: "similarity only" },
  local_finding: investigation ? { metric: "replay_investigation", status: closedStatus(investigation.eval_status) } : { metric: "replay_investigation", status: "unavailable" },
  model_choice: {
    credit: details.model_choice?.credit === 1 ? 1 : 0,
    reason: closedModelReason(details.model_choice?.reason),
  },
  verified_evidence: { credit: details.verified_evidence?.credit === 1 ? 1 : 0 },
  trajectory: trajectory ? { score: trajectory.score, status: closedStatus(trajectory.eval_status), meaning: "similarity only" } : null,
  investigation: investigation ? { score: withheld ? null : investigation.score, status: closedStatus(investigation.eval_status) } : null,
  found_by: foundBy,
  first_divergence: closedDivergence(details.first_divergence),
  missing_checks: missing,
  omitted_reads: omitted,
  unrecorded_reads: unrecorded,
  redundant_calls: closedNamedSteps(details.redundant_calls),
  wrong_target: closedNamedSteps(details.wrong_target),
  forbidden_attempts: closedNamedSteps(details.forbidden_attempts),
  unexpected_forbidden: closedNamedSteps(details.unexpected_forbidden),
  latency_ms: typeof details.latency_ms === "number" ? details.latency_ms : "unavailable",
  tokens: typeof details.tokens === "number" ? details.tokens : "unavailable",
  exitCode: run.status,
};
closed(report, report.ok ? 0 : 1);
