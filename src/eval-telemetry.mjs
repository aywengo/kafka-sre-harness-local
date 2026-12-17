// What one run of triage, health, diagnose or options adds to the eval
// telemetry: the entries appendEvalTrace (src/memory-traces.mjs) writes. Each
// entry holds counts, closed words and a normalized model label, worked out
// here from the run's own result. No text of the run goes in: no warning
// sentence, no finding, no property, no command, no environment and no path.

import { EVAL_MODEL_NONE, normalizeEvalModel } from "./memory-traces.mjs";
import { scrubText } from "./scrub.mjs";

const list = (value) => (Array.isArray(value) ? value : []);

function evalModel(model) {
  return model?.used === true ? normalizeEvalModel(model.model) : EVAL_MODEL_NONE;
}

// triage or health: a tick is health when it ran the strimzi-health playbook.
export function reportSurface(memoryKind, report) {
  if (memoryKind === "health") return "health";
  if (memoryKind === "tick") return report?.playbook === "strimzi-health" ? "health" : "triage";
  return "triage";
}

// One eval entry for the run, and one grounding entry when a model answered.
export function reportEvalEntries(report, { surface, incidentText = "" } = {}) {
  const model = evalModel(report?.model);
  const used = report?.model?.used === true;
  const outcome = report?.verification?.outcome ?? (used ? "nothing-to-check" : "");
  const retries = Number.isInteger(report?.verification?.retries) ? report.verification.retries : 0;
  const counts = {
    observed_collectors: list(report?.collectors).length,
    not_checked_count: list(report?.gaps).length,
    abstention_count: list(report?.abstentions).length,
    answered_unread: used && report.clusterRead === "unread" ? 1 : 0,
    scrub_hits: typeof incidentText === "string" && scrubText(incidentText) !== incidentText ? 1 : 0,
    model_answers: used ? 1 : 0,
    pass1_clean: used && (outcome === "verified" || outcome === "nothing-to-check") && retries === 0 ? 1 : 0,
    repaired: used && (outcome === "repaired" || outcome === "withdrawn") ? 1 : 0,
    quarantined: used && outcome === "fail-closed" ? 1 : 0,
    truncated: report?.model?.lengthStop === true ? 1 : 0,
  };
  if (Array.isArray(report?.observedCollectors)) counts.mapped_collectors = report.observedCollectors.length;
  // Only what the prose review measured (report.modelProseGate, set by triage
  // when a model answered). Without it the counts are left out, not 0.
  const gate = used ? report?.modelProseGate : null;
  for (const name of ["prose_commands_stripped", "forged_claims", "refused_model_scores"]) {
    if (Number.isInteger(gate?.[name]) && gate[name] >= 0) counts[name] = gate[name];
  }
  const entries = [{ kind: "eval", surface, model, counts }];
  if (used) {
    const warnings = {};
    for (const code of list(report.modelContradictionCodes)) warnings[code] = (warnings[code] ?? 0) + 1;
    entries.push({ kind: "grounding", surface, model, warnings });
  }
  return entries;
}

// A diagnose run: the plan's collectors, what was observed, what was not.
export function diagnoseEvalEntry(summary) {
  return {
    kind: "eval",
    surface: "diagnose",
    model: EVAL_MODEL_NONE,
    counts: {
      mapped_collectors: list(summary?.mappedCollectors).length,
      unmapped_collectors: list(summary?.unmappedCollectors).length,
      observed_collectors: list(summary?.observedCollectors).length,
      not_checked_count: list(summary?.notChecked).length,
      abstention_count: list(summary?.abstentions).length,
      refused_or_malformed_calls: list(summary?.skipped).length,
    },
  };
}

// An options run: how many options, how many refused, which backend.
export function optionsEvalEntry(result, { model } = {}) {
  const options = list(result?.options);
  return {
    kind: "eval",
    surface: "options",
    model: result?.backendUsed === true ? normalizeEvalModel(model) : EVAL_MODEL_NONE,
    counts: {
      option_count: options.length,
      refused_or_malformed_calls: options.filter((entry) => entry?.blocked === true).length,
      mapped_collectors: list(result?.requiredCollectors).length,
      observed_collectors: list(result?.observedCollectors).length,
    },
    option_eval: { backend: result?.backend, operator: "shown" },
  };
}
