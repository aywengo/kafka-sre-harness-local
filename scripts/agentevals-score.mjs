#!/usr/bin/env node
// Score saved OTLP replay traces with either the zero-dependency offline Node
// scorer (--offline) or the real pinned AgentEvals CLI (--bin / default).
// Deterministic metrics only. No serve, no judge, no collector. Scores are
// strictly advisory and grant no authority.

import { spawnSync } from "node:child_process";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  REVIEWED_SCENARIO_IDS,
  allowTrajectoryMatchType,
  buildClosedScoreReport,
  loadReviewedExpectation,
  matchesPinnedCliVersion,
  parseStrictOtlpTrace,
  reviewedScenarioId,
  scoreTraceOffline,
  validateExternalCliOutput,
} from "../src/replay-otlp.mjs";
import { decodeStrictJson } from "../src/verifier-input.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const PIN = "0.19.0";
const REVIEWED = new Set(REVIEWED_SCENARIO_IDS);

function usage() {
  return "node scripts/agentevals-score.mjs --trace <file> --scenario <id> [--offline | --bin <agentevals>] [--trajectory-match-type any_order|in_order|exact]";
}

function arg(name) {
  const index = process.argv.indexOf(name);
  if (index === -1) return "";
  return process.argv[index + 1] ?? "";
}

function hasFlag(name) {
  return process.argv.includes(name);
}

function closed(report, code) {
  const out = Object.hasOwn(report, "published_pass") ? report : { ...report, published_pass: false };
  process.stdout.write(`${JSON.stringify(out, null, 2)}\n`);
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

async function main() {
  const trace = arg("--trace");
  const scenarioArg = arg("--scenario");
  const offline = hasFlag("--offline");
  const matchTypeArg = arg("--trajectory-match-type") || "any_order";
  const scorer = offline ? "node-offline" : "agentevals-cli";
  if (!trace || !scenarioArg) {
    process.stderr.write(`${usage()}\n`);
    process.exit(2);
  }

  const scenario = reviewedScenarioId(scenarioArg);
  if (!scenario || !REVIEWED.has(scenario) || scenario !== scenarioArg) {
    closed({
      advisory: true,
      grants_authority: false,
      scorer,
      ok: false,
      incomplete: false,
      reason: "scenario is not a reviewed case",
      scenario: "unavailable",
      withheld_scores: true,
      part4_model_comparison: "unavailable",
    }, 2);
  }

  const matchType = allowTrajectoryMatchType(matchTypeArg);
  if (!matchType) {
    closed({
      advisory: true,
      grants_authority: false,
      scorer,
      ok: false,
      incomplete: false,
      reason: "invalid trajectory match type",
      scenario,
      withheld_scores: true,
      part4_model_comparison: "unavailable",
    }, 2);
  }

  let raw = "";
  try {
    raw = await readFile(trace, "utf8");
  } catch {
    closed({
      advisory: true,
      grants_authority: false,
      scorer,
      ok: false,
      incomplete: true,
      reason: "trace file is unreadable",
      scenario,
      withheld_scores: true,
      part4_model_comparison: "unavailable",
    }, 2);
  }

  if (offline) {
    const scored = await scoreTraceOffline({ raw, scenario, root, matchType });
    closed(scored.report, scored.exitCode);
  }

  const checked = parseStrictOtlpTrace(raw, scenario);
  if (!checked.ok) {
    closed({
      advisory: true,
      grants_authority: false,
      scorer,
      ok: false,
      incomplete: true,
      reason: checked.reason,
      scenario,
      withheld_scores: true,
      part4_model_comparison: "unavailable",
    }, 1);
  }

  let binInfo;
  try {
    binInfo = await resolveBin();
  } catch {
    closed({
      advisory: true,
      grants_authority: false,
      scorer,
      ok: false,
      incomplete: false,
      reason: "pinned CLI unavailable",
      scenario,
      withheld_scores: true,
      part4_model_comparison: "unavailable",
    }, 2);
  }
  const { bin, versionText } = binInfo;
  if (!matchesPinnedCliVersion(versionText, PIN)) {
    closed({
      advisory: true,
      grants_authority: false,
      scorer,
      ok: false,
      incomplete: false,
      reason: "pinned CLI unavailable",
      scenario,
      withheld_scores: true,
      part4_model_comparison: "unavailable",
    }, 2);
  }

  const loaded = await loadReviewedExpectation(root, scenario);
  if (!loaded.ok) {
    closed({
      advisory: true,
      grants_authority: false,
      scorer,
      ok: false,
      incomplete: false,
      reason: loaded.reason,
      scenario,
      withheld_scores: true,
      part4_model_comparison: "unavailable",
    }, 2);
  }

  const run = spawnSync(bin, [
    "run", path.resolve(trace),
    "--eval-set", path.resolve(loaded.evalSetPath),
    "--config", path.resolve(loaded.configPath),
    "--trajectory-match-type", matchType,
    "-o", "json",
  ], { encoding: "utf8", cwd: path.join(root, "fixtures", "agentevals") });

  const decoded = decodeStrictJson(run.stdout);
  const validated = decoded.ok
    ? validateExternalCliOutput(decoded.value, {
      trajectoryThreshold: loaded.config.trajectory_threshold,
      investigationThreshold: loaded.config.investigation_threshold,
      traceDocument: checked.document,
      config: loaded.config,
      expectedTools: loaded.expectedTools,
      matchType,
      exitCode: run.status,
      signal: run.signal,
    })
    : { ok: false, reason: "pinned CLI output is invalid" };
  if (!validated.ok) {
    closed({
      advisory: true,
      grants_authority: false,
      scorer: "agentevals-cli",
      ok: false,
      published_pass: false,
      incomplete: true,
      reason: validated.reason,
      scenario,
      withheld_scores: true,
      part4_model_comparison: "unavailable",
    }, 2);
  }

  const report = buildClosedScoreReport({
    scorer: "agentevals-cli",
    pin: PIN,
    command: `agentevals run --eval-set ${path.basename(loaded.evalSetPath)} --config ${path.basename(loaded.configPath)} --trajectory-match-type ${matchType} -o json`,
    matchType,
    trajectory: validated.trajectory,
    investigation: validated.investigation,
    cliRefusedTrace: false,
    exitCode: run.status,
  });
  closed(report, report.ok ? 0 : 1);
}

try {
  await main();
} catch {
  const offline = hasFlag("--offline");
  closed({
    advisory: true,
    grants_authority: false,
    scorer: offline ? "node-offline" : "agentevals-cli",
    ok: false,
    incomplete: true,
    reason: "scorer internal error",
    scenario: "unavailable",
    withheld_scores: true,
    part4_model_comparison: "unavailable",
  }, 1);
}
