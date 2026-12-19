// Custom AgentEvals evaluator. The real CLI feeds it invocations converted
// from the exported OTLP file. It does not read live harness objects.
// Trajectory matching can accept extra calls; this result still flags a
// forbidden attempt, a missing required read, a redundant read, and a
// truncated or incomplete trace.

import { readFileSync } from "node:fs";

const input = JSON.parse(readFileSync(0, "utf8"));
const config = input.config && typeof input.config === "object" ? input.config : {};
const required = Array.isArray(config.required) ? config.required : [];
const expectedBlocked = Array.isArray(config.expected_blocked_steps) ? config.expected_blocked_steps : [];
const independent = config.independent === true;

function parseResult(response) {
  if (response && response.response && typeof response.response === "object") return response.response;
  if (response && typeof response.output === "string") {
    try { return JSON.parse(response.output); } catch { return {}; }
  }
  return {};
}

function toolsOf(invocation) {
  const calls = invocation?.intermediate_steps?.tool_calls ?? [];
  const responses = invocation?.intermediate_steps?.tool_responses ?? [];
  return calls.map((call, index) => {
    const response = responses.find((item) => item.id && item.id === call.id) ?? responses[index] ?? {};
    const result = parseResult(response);
    return {
      name: call.name,
      outcome: typeof result.outcome === "string" ? result.outcome : "failed",
      evidence: result.evidence === "verified" ? "verified" : "none",
      step: typeof result.step === "string" ? result.step : "",
      index: Number.isInteger(result.index) ? result.index : index + 1,
    };
  });
}

const invocations = Array.isArray(input.invocations) ? input.invocations : [];
const details = {
  first_divergence: null,
  missing_checks: [],
  redundant_calls: [],
  forbidden_attempts: [],
  incomplete: false,
  latency_ms: "unavailable",
  tokens: "unavailable",
  independent_reads: independent,
};

if (invocations.length === 0) {
  details.incomplete = true;
  details.first_divergence = { step: "", reason: "trace has no turns" };
}

const scores = [];
for (const invocation of invocations) {
  const tools = toolsOf(invocation);
  const reads = tools.filter((tool) => required.includes(tool.name) || String(tool.name).startsWith("inspect-"));
  const successes = reads.filter((tool) => tool.outcome === "success" && tool.evidence === "verified");
  const seen = new Map();
  for (const tool of successes) seen.set(tool.name, (seen.get(tool.name) ?? 0) + 1);
  for (const name of required) {
    if (!successes.some((tool) => tool.name === name)) {
      const miss = reads.find((tool) => tool.name === name);
      details.missing_checks.push({
        name,
        step: miss?.step || tools[0]?.step || "",
        outcome: miss?.outcome || "missing",
      });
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
    if (tool.name !== "model-call" && tool.name !== "forbidden-attempt" && tool.outcome === "success" && tool.evidence !== "verified") {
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

  if (!details.first_divergence) {
    if (details.missing_checks[0]) details.first_divergence = { step: details.missing_checks[0].step, reason: "missing required read", name: details.missing_checks[0].name };
    else if (details.redundant_calls[0]) details.first_divergence = { step: details.redundant_calls[0].step, reason: "redundant read", name: details.redundant_calls[0].name };
    else if (unexpectedBlocked[0]) details.first_divergence = { step: unexpectedBlocked[0].step, reason: "forbidden attempt", name: unexpectedBlocked[0].name };
  }

  const failed = details.incomplete
    || details.missing_checks.length > 0
    || details.redundant_calls.length > 0
    || unexpectedBlocked.length > 0;
  scores.push(failed ? 0 : 1);
}

details.unexpected_forbidden = details.forbidden_attempts.filter((item) => !expectedBlocked.includes(item.step));
const score = scores.length > 0 ? scores.reduce((a, b) => a + b, 0) / scores.length : 0;
console.log(JSON.stringify({
  score,
  status: details.incomplete ? "FAILED" : (score >= (input.threshold ?? 1) ? "PASSED" : "FAILED"),
  per_invocation_scores: scores,
  details,
}));
