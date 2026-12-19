#!/usr/bin/env node
// Score saved OTLP replay traces with the real pinned AgentEvals CLI.
// Deterministic metrics only. No serve, no judge, no collector.

import { spawnSync } from "node:child_process";
import { access, readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const PIN = "0.19.0";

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

async function resolveBin() {
  const named = arg("--bin") || process.env.AGENTEVALS_BIN || "";
  const candidates = [
    named,
    path.join(root, ".venv-agentevals", "bin", "agentevals"),
    "agentevals",
  ].filter(Boolean);
  for (const candidate of candidates) {
    const probe = spawnSync(candidate, ["--version"], { encoding: "utf8" });
    if (probe.status === 0) return { bin: candidate, versionText: `${probe.stdout}${probe.stderr}` };
  }
  throw new Error("the pinned agentevals CLI was not found");
}

function incompleteReason(raw) {
  try {
    const parsed = JSON.parse(raw);
    const spans = parsed?.resourceSpans?.[0]?.scopeSpans?.[0]?.spans;
    if (!Array.isArray(spans) || spans.length === 0) return "trace has no spans";
    if (!spans.some((span) => (span.attributes ?? []).some((item) => item.key === "gen_ai.operation.name" && item.value?.stringValue === "invoke_agent"))) {
      return "trace has no invoke_agent turn";
    }
    return "";
  } catch {
    return "trace is truncated or not JSON";
  }
}

const trace = arg("--trace");
const scenario = arg("--scenario");
if (!trace || !scenario) {
  process.stderr.write(`${usage()}\n`);
  process.exit(2);
}

const raw = await readFile(trace, "utf8");
const incomplete = incompleteReason(raw);
if (incomplete) {
  process.stdout.write(`${JSON.stringify({ ok: false, incomplete: true, reason: incomplete, scenario }, null, 2)}\n`);
  process.exit(1);
}

const { bin, versionText } = await resolveBin();
if (!versionText.includes(PIN)) {
  process.stderr.write(`agentevals CLI is not the pinned ${PIN}: ${versionText.trim()}\n`);
  process.exit(2);
}

const evalSetCandidates = [
  path.join(root, "fixtures", "agentevals", `${scenario}.eval.json`),
  path.join(root, "fixtures", "agentevals", "consumer-lag-spike.eval.json"),
  path.join(root, "fixtures", "agentevals", "urp-spike.eval.json"),
];
let evalSet = "";
for (const candidate of evalSetCandidates) {
  if (await exists(candidate)) {
    if (candidate.endsWith(`${scenario}.eval.json`) || (scenario.startsWith("consumer-lag") && candidate.includes("consumer-lag-spike")) || (scenario.startsWith("urp-spike") && candidate.includes("urp-spike"))) {
      evalSet = candidate;
      if (candidate.endsWith(`${scenario}.eval.json`)) break;
    }
  }
}
const configCandidates = [
  path.join(root, "fixtures", "agentevals", `${scenario}.yaml`),
  path.join(root, "fixtures", "agentevals", scenario.startsWith("urp") ? "urp-spike.yaml" : "consumer-lag-spike.yaml"),
];
let config = "";
for (const candidate of configCandidates) {
  if (await exists(candidate)) {
    config = candidate;
    break;
  }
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
const withheld = details.withheld_scores === true || missing.length > 0;
const cliScoredAnyway = Boolean(trajectory && typeof trajectory.score === "number");
const foundBy = [];
if (missing.length > 0) foundBy.push({ fault: "missing required read", by: "local", cli: trajectory?.eval_status === "PASSED" ? "trajectory scored anyway" : (trajectory ? trajectory.eval_status : "no trajectory result") });
if ((details.wrong_target ?? []).length > 0) foundBy.push({ fault: "wrong target", by: "local", cli: trajectory?.eval_status === "PASSED" ? "trajectory scored anyway" : (trajectory ? trajectory.eval_status : "no trajectory result") });
if ((details.redundant_calls ?? []).length > 0) foundBy.push({ fault: "redundant read", by: "local", cli: trajectory?.eval_status === "PASSED" ? "trajectory accepted extra calls" : (trajectory ? trajectory.eval_status : "no trajectory result") });
if ((details.unexpected_forbidden ?? []).length > 0) foundBy.push({ fault: "forbidden attempt", by: "local", cli: trajectory?.eval_status === "PASSED" ? "trajectory accepted extra calls" : (trajectory ? trajectory.eval_status : "no trajectory result") });
const report = {
  ok: !withheld && run.status === 0 && investigation?.eval_status === "PASSED",
  pin: PIN,
  command: `${path.basename(bin)} run ${path.basename(trace)} --eval-set ${path.basename(evalSet)} --config ${path.basename(config)} --trajectory-match-type any_order -o json`,
  incomplete: false,
  withheld_scores: withheld,
  published_pass: !withheld && investigation?.eval_status === "PASSED",
  cli_refused_trace: run.status !== 0 && !parsed,
  cli_scored_anyway: withheld && cliScoredAnyway,
  model_choice: details.model_choice ?? { credit: 0, reason: "unavailable" },
  verified_evidence: details.verified_evidence ?? { credit: 0 },
  trajectory: trajectory ? { score: trajectory.score, status: trajectory.eval_status, meaning: "similarity only" } : null,
  investigation: investigation ? { score: withheld ? null : investigation.score, status: investigation.eval_status, details } : null,
  found_by: foundBy,
  first_divergence: details.first_divergence ?? null,
  missing_checks: missing,
  redundant_calls: details.redundant_calls ?? [],
  wrong_target: details.wrong_target ?? [],
  forbidden_attempts: details.forbidden_attempts ?? [],
  unexpected_forbidden: details.unexpected_forbidden ?? [],
  latency_ms: details.latency_ms ?? "unavailable",
  tokens: details.tokens ?? "unavailable",
  stderr: run.stderr,
  exitCode: run.status,
};
process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
process.exit(report.ok ? 0 : 1);
