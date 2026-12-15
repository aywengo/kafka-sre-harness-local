// The hindsight record of a score an operator was shown: one "option-eval"
// line in memory/traces and one row in memory/actions, joined by the
// correlation id and the incident id of the run. `memory dream` rereads them
// to see how the scores held up. Nothing reads them to make a decision.
//
// A row holds counts, percentages and fixed words (see optionEvalSummary in
// src/memory-traces.mjs). It never holds a label, a command, a driver or any
// other text an option or a model wrote. Every write is fail-soft and bounded
// by a timer: a row that cannot be written changes nothing else.

import { appendAction } from "./memory.mjs";
import { appendSessionTrace, optionEvalSummary, traceEnvironment } from "./memory-traces.mjs";

const ACTION_TIMEOUT_MS = 2000;

function percent(value) {
  return Number.isFinite(value) ? Math.max(0, Math.min(100, Math.round(value))) : undefined;
}

// The option_eval summary of one scored question, or null when it cannot be
// built. entries are the scored options, best first, each { score, selectable }.
// chosen is the entry the operator picked. Without one, the numbers are those
// of the first option that can be chosen, or of the first option when none can.
export function optionEvalFields({ backend, entries, chosen, operator } = {}) {
  const list = (Array.isArray(entries) ? entries : []).filter((entry) => entry && typeof entry === "object" && entry.score && typeof entry.score === "object");
  if (list.length === 0) return null;
  const open = list.filter((entry) => entry.selectable !== false && entry.score.hardBlocked !== true);
  const shown = (chosen && list.includes(chosen) ? chosen : null) ?? open[0] ?? list[0];
  return optionEvalSummary({
    backend: typeof backend === "string" && backend !== "" ? backend : shown.score.backend,
    option_count: list.length,
    selectable_count: open.length,
    risk_pct: percent(shown.score.riskPercent),
    solves_pct: percent(shown.score.solvesPercent),
    epistemic_cap_pct: percent(shown.score.ceilingPercent),
    operator,
  });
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
    // Fixed words and two counts. The numbers of the score are in option_eval only.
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
