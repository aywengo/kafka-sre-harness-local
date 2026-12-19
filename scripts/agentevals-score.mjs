#!/usr/bin/env node
// Score saved OTLP replay traces with the real pinned AgentEvals CLI.
// Deterministic metrics only. No serve, no judge, no collector.

import { spawnSync } from "node:child_process";
import { access, readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { REVIEWED_SCENARIO_IDS, reviewedScenarioId, traceCounts } from "../src/replay-otlp.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const PIN = "0.19.0";
const REVIEWED = new Set(REVIEWED_SCENARIO_IDS);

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
  const candidates = [
    named,
    path.join(root, ".venv-agentevals", "bin", "agentevals"),
    "agentevals",
  ].filter(Boolean);
  for (const candidate of candidates) {
    const resolved = candidate.includes("/") || candidate.includes("\\") ? path.resolve(candidate) : candidate;
    const probe = spawnSync(resolved, ["--version"], { encoding: "utf8" });
    if (probe.status === 0) return { bin: resolved, versionText: `${probe.stdout}${probe.stderr}` };
  }
  throw new Error("missing-cli");
}

function incompleteReason(raw) {
  try {
    const parsed = JSON.parse(raw);
    const counts = traceCounts(parsed);
    if (!counts) return "trace has no spans";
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
const incomplete = incompleteReason(raw);
if (incomplete) {
  closed({ ok: false, incomplete: true, reason: incomplete, scenario, withheld_scores: true }, 1);
}

let binInfo;
try {
  binInfo = await resolveBin();
} catch {
  process.stderr.write("the pinned agentevals CLI was not found\n");
  process.exit(2);
}
const { bin, versionText } = binInfo;
if (!versionText.includes(PIN)) {
  process.stderr.write(`agentevals CLI is not the pinned ${PIN}\n`);
  process.exit(2);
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
const missing = Array.isArray(details.missing_checks) ? details.missing_checks : [];
const omitted = Array.isArray(details.omitted_reads) ? details.omitted_reads : [];
const unrecorded = Array.isArray(details.unrecorded_reads) ? details.unrecorded_reads : [];
const withheld = details.withheld_scores === true || missing.length > 0 || omitted.length > 0 || unrecorded.length > 0;
const cliScoredAnyway = Boolean(trajectory && typeof trajectory.score === "number");
const cliStatus = trajectory ? trajectory.eval_status : "no trajectory result";
const foundBy = [];
if (unrecorded.length > 0) foundBy.push({ fault: "attempted unrecorded read", by: "local", cli: cliStatus === "PASSED" ? "trajectory scored anyway" : cliStatus });
if (omitted.length > 0) foundBy.push({ fault: "omitted required read", by: "local", cli: cliStatus === "PASSED" ? "trajectory scored anyway" : cliStatus });
if (missing.length > 0 && unrecorded.length === 0 && omitted.length === 0) foundBy.push({ fault: "missing required read", by: "local", cli: cliStatus === "PASSED" ? "trajectory scored anyway" : cliStatus });
if ((details.wrong_target ?? []).length > 0) foundBy.push({ fault: details.wrong_target.some((item) => item.target === "none") ? "absent target" : "wrong target", by: "local", cli: cliStatus === "PASSED" ? "trajectory scored anyway" : cliStatus });
if ((details.redundant_calls ?? []).length > 0) foundBy.push({ fault: "redundant read", by: "local", cli: cliStatus === "PASSED" ? "trajectory accepted extra calls" : cliStatus });
if ((details.unexpected_forbidden ?? []).length > 0) foundBy.push({ fault: "forbidden attempt", by: "local", cli: cliStatus === "PASSED" ? "trajectory accepted extra calls" : cliStatus });
const report = {
  ok: !withheld && run.status === 0 && investigation?.eval_status === "PASSED",
  pin: PIN,
  command: `${path.basename(bin)} run ${path.basename(trace)} --eval-set ${path.basename(evalSet)} --config ${path.basename(config)} --trajectory-match-type any_order -o json`,
  incomplete: false,
  withheld_scores: withheld,
  published_pass: !withheld && investigation?.eval_status === "PASSED",
  cli_refused_trace: run.status !== 0 && !parsed,
  cli_scored_anyway: withheld && cliScoredAnyway,
  cli_finding: trajectory ? { metric: "tool_trajectory_avg_score", status: trajectory.eval_status, meaning: "similarity only" } : { metric: "tool_trajectory_avg_score", status: "unavailable", meaning: "similarity only" },
  local_finding: investigation ? { metric: "replay_investigation", status: investigation.eval_status } : { metric: "replay_investigation", status: "unavailable" },
  model_choice: details.model_choice ?? { credit: 0, reason: "unavailable" },
  verified_evidence: details.verified_evidence ?? { credit: 0 },
  trajectory: trajectory ? { score: trajectory.score, status: trajectory.eval_status, meaning: "similarity only" } : null,
  investigation: investigation ? { score: withheld ? null : investigation.score, status: investigation.eval_status, details } : null,
  found_by: foundBy,
  first_divergence: details.first_divergence ?? null,
  missing_checks: missing,
  omitted_reads: omitted,
  unrecorded_reads: unrecorded,
  redundant_calls: details.redundant_calls ?? [],
  wrong_target: details.wrong_target ?? [],
  forbidden_attempts: details.forbidden_attempts ?? [],
  unexpected_forbidden: details.unexpected_forbidden ?? [],
  latency_ms: details.latency_ms ?? "unavailable",
  tokens: details.tokens ?? "unavailable",
  exitCode: run.status,
};
closed(report, report.ok ? 0 : 1);
