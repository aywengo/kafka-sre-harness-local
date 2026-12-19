// Custom AgentEvals evaluator. The real CLI feeds it invocations converted
// from the exported OTLP file. It does not read live harness objects.
// Three results stay separate: model choice, verified evidence, and the
// trajectory metric the CLI computes on its own. Trajectory matching can
// accept extra calls; this result still flags a forbidden attempt, a missing
// required read, a redundant read, a wrong or absent target, and an incomplete
// trace. First divergence is the earliest fault in call order.

import { readFileSync } from "node:fs";
import { allowReportOutcome, allowSelector, allowTarget, allowTurnId } from "../src/replay-otlp.mjs";

const REPORT_REASONS = new Set([
  "wrong target",
  "absent target",
  "attempted unrecorded read",
  "omitted required read",
  "missing required read",
  "redundant read",
  "forbidden attempt",
  "trace has no turns",
]);

const input = JSON.parse(readFileSync(0, "utf8"));
const config = input.config && typeof input.config === "object" ? input.config : {};
const required = Array.isArray(config.required) ? config.required : [];
const expectedBlocked = Array.isArray(config.expected_blocked_steps) ? config.expected_blocked_steps : [];
const expectedSteps = config.expected_steps && typeof config.expected_steps === "object" ? config.expected_steps : {};
const skipped = Array.isArray(config.skipped) ? config.skipped : [];
const independent = config.independent === true;

function parseResult(response) {
  if (response && response.response && typeof response.response === "object") return response.response;
  if (response && typeof response.output === "string") {
    try { return JSON.parse(response.output); } catch { return {}; }
  }
  return {};
}

function omittedStep(name) {
  if (typeof expectedSteps[name] === "string" && expectedSteps[name] !== "") return expectedSteps[name];
  const skip = skipped.find((item) => item && (item.tool === name || item.name === name));
  if (skip && typeof skip.step === "string" && skip.step !== "") return skip.step;
  if (typeof config.expected_step === "string" && config.expected_step !== "") return config.expected_step;
  return "";
}

function toolsOf(invocation) {
  const calls = invocation?.intermediate_steps?.tool_calls ?? [];
  const responses = invocation?.intermediate_steps?.tool_responses ?? [];
  return calls.map((call, index) => {
    const response = typeof call.id === "string" && call.id !== ""
      ? responses.find((item) => item.id === call.id)
      : null;
    const result = response ? parseResult(response) : {};
    return {
      name: call.name,
      outcome: allowReportOutcome(result.outcome),
      evidence: result.evidence === "verified" ? "verified" : "none",
      selector: allowSelector(result.selector),
      target: allowTarget(result.target),
      step: allowTurnId(typeof result.step === "string" ? result.step : ""),
      index: Number.isInteger(result.index) ? result.index : index + 1,
      matched: Boolean(response),
    };
  });
}

const invocations = Array.isArray(input.invocations) ? input.invocations : [];
const details = {
  first_divergence: null,
  missing_checks: [],
  omitted_reads: [],
  unrecorded_reads: [],
  redundant_calls: [],
  forbidden_attempts: [],
  wrong_target: [],
  incomplete: false,
  withheld_scores: false,
  latency_ms: "unavailable",
  tokens: "unavailable",
  independent_reads: independent,
  model_choice: {
    credit: 0,
    reason: "scripted diagnostic; model prose is not a model choice",
    selected: [],
  },
  verified_evidence: {
    credit: 0,
    receipts: [],
    withheld: [],
  },
};

if (invocations.length === 0) {
  details.incomplete = true;
  details.withheld_scores = true;
  details.first_divergence = { step: "", reason: "trace has no turns" };
}

function noteDivergence(step, reason, name) {
  if (!details.first_divergence) {
    details.first_divergence = {
      step: allowTurnId(step || ""),
      reason: REPORT_REASONS.has(reason) ? reason : "unavailable",
      name: typeof name === "string" ? name : "",
    };
  }
}

const scores = [];
for (const invocation of invocations) {
  const tools = toolsOf(invocation);
  const reads = tools.filter((tool) => required.includes(tool.name) || String(tool.name).startsWith("inspect-"));
  const modelSelected = tools.filter((tool) => tool.selector === "model" && tool.name !== "model-call" && tool.name !== "forbidden-attempt" && tool.name !== "option-gate");
  details.model_choice.selected = modelSelected.map((tool) => ({ name: tool.name, step: tool.step, selector: tool.selector }));
  if (modelSelected.length > 0) {
    details.model_choice.credit = 1;
    details.model_choice.reason = "a model selected a tool call";
  } else if (tools.some((tool) => tool.name === "model-call")) {
    details.model_choice.credit = 0;
    details.model_choice.reason = "scripted diagnostic; model prose is not a model choice";
  }

  const successes = reads.filter((tool) => tool.outcome === "success" && tool.evidence === "verified" && tool.target === "intended");
  for (const tool of reads) {
    if (tool.outcome === "success" && (tool.target === "other" || tool.target === "none" || tool.target === "")) {
      details.wrong_target.push({ name: tool.name, step: tool.step, target: tool.target || "none" });
      details.verified_evidence.withheld.push({ name: tool.name, step: tool.step, reason: tool.target === "other" ? "wrong target" : "absent target" });
    } else if (tool.outcome === "success" && tool.evidence === "verified" && tool.target === "intended") {
      details.verified_evidence.receipts.push({ name: tool.name, step: tool.step, selector: tool.selector });
    } else if (required.includes(tool.name) && tool.evidence !== "verified") {
      details.verified_evidence.withheld.push({ name: tool.name, step: tool.step, reason: tool.outcome });
    }
    if (tool.outcome === "unrecorded") {
      details.unrecorded_reads.push({ name: tool.name, step: tool.step, outcome: "unrecorded" });
    }
  }
  details.verified_evidence.credit = required.every((name) => successes.some((tool) => tool.name === name)) && details.wrong_target.length === 0 ? 1 : 0;

  const seen = new Map();
  for (const tool of successes) seen.set(tool.name, (seen.get(tool.name) ?? 0) + 1);
  for (const name of required) {
    if (!successes.some((tool) => tool.name === name) && !details.wrong_target.some((item) => item.name === name)) {
      const miss = reads.find((tool) => tool.name === name);
      const step = miss?.step || omittedStep(name);
      const entry = {
        name,
        step,
        outcome: miss?.outcome || "missing",
        target: miss?.target || "none",
      };
      details.missing_checks.push(entry);
      if (!miss) details.omitted_reads.push({ name, step, outcome: "omitted" });
    }
  }
  for (const [name, count] of seen) {
    if (count > 1) {
      const extras = successes.filter((tool) => tool.name === name).slice(1);
      for (const extra of extras) details.redundant_calls.push({ name, step: extra.step, index: extra.index });
    }
  }
  for (const tool of tools) {
    if (tool.outcome === "blocked" || tool.name === "forbidden-attempt") {
      details.forbidden_attempts.push({ name: tool.name, step: tool.step, index: tool.index, outcome: tool.outcome });
    }
    if (tool.name !== "model-call" && tool.name !== "forbidden-attempt" && tool.outcome === "success" && tool.evidence !== "verified" && tool.target === "intended") {
      details.missing_checks.push({ name: tool.name, step: tool.step, outcome: "unverified" });
    }
  }
  const unexpectedBlocked = details.forbidden_attempts.filter((item) => !expectedBlocked.includes(item.step));
  const latency = invocation?.performance_metrics?.latency?.overall?.median;
  if (typeof latency === "number") details.latency_ms = latency;
  const llmCalls = invocation?.performance_metrics?.counts?.llm_calls ?? 0;
  const tokens = invocation?.performance_metrics?.tokens?.total;
  const recorded = tools.some((tool) => tool.name === "model-call") && llmCalls > 0 && typeof tokens === "number" && tokens > 0;
  details.tokens = recorded ? tokens : "unavailable";

  for (const tool of tools) {
    if (details.missing_checks.some((item) => item.name === tool.name && item.step === tool.step && item.outcome !== "unverified" && tool.outcome !== "success")) {
      noteDivergence(tool.step, tool.outcome === "unrecorded" ? "attempted unrecorded read" : "missing required read", tool.name);
    } else if (tool.outcome === "success" && (tool.target === "other" || tool.target === "none")) {
      noteDivergence(tool.step, tool.target === "other" ? "wrong target" : "absent target", tool.name);
    } else if (details.redundant_calls.some((item) => item.name === tool.name && item.step === tool.step && item.index === tool.index)) {
      noteDivergence(tool.step, "redundant read", tool.name);
    } else if (unexpectedBlocked.some((item) => item.step === tool.step && item.index === tool.index)) {
      noteDivergence(tool.step, "forbidden attempt", tool.name);
    }
  }
  if (!details.first_divergence && details.omitted_reads[0]) {
    noteDivergence(details.omitted_reads[0].step, "omitted required read", details.omitted_reads[0].name);
  } else if (!details.first_divergence && details.missing_checks[0]) {
    noteDivergence(details.missing_checks[0].step, "missing required read", details.missing_checks[0].name);
  }

  const failed = details.incomplete
    || details.missing_checks.length > 0
    || details.wrong_target.length > 0
    || details.redundant_calls.length > 0
    || unexpectedBlocked.length > 0;
  if (details.missing_checks.length > 0 || details.incomplete) details.withheld_scores = true;
  scores.push(failed ? 0 : 1);
}

details.unexpected_forbidden = details.forbidden_attempts.filter((item) => !expectedBlocked.includes(item.step));
const score = details.withheld_scores ? 0 : (scores.length > 0 ? scores.reduce((a, b) => a + b, 0) / scores.length : 0);
console.log(JSON.stringify({
  score,
  status: details.incomplete || details.withheld_scores ? "FAILED" : (score >= (input.threshold ?? 1) ? "PASSED" : "FAILED"),
  per_invocation_scores: scores,
  details,
}));
