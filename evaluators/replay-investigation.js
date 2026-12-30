// Custom AgentEvals evaluator. The real CLI feeds it invocations converted
// from the exported OTLP file. It does not read live harness objects.
// Three results stay separate: model choice, verified evidence, and the
// trajectory metric the CLI computes on its own. Trajectory matching can
// accept extra calls; this result still flags a forbidden attempt, a missing
// required read, a redundant read, a wrong or absent target, and an incomplete
// trace. First divergence is the earliest provable fault in turn and call
// order (withheld as null when tool-only inputs cannot recover step order).

import { readFileSync } from "node:fs";
import { evaluateInvocations } from "../src/replay-otlp.mjs";
import { decodeStrictJson } from "../src/verifier-input.mjs";

const decoded = decodeStrictJson(readFileSync(0, "utf8"));
if (!decoded.ok || !decoded.value || typeof decoded.value !== "object" || Array.isArray(decoded.value)) {
  console.log(JSON.stringify({
    score: 0,
    status: "FAILED",
    per_invocation_scores: [],
    details: {
      advisory: true,
      grants_authority: false,
      first_divergence: { step: "", reason: "trace has no turns", name: "other" },
      missing_checks: [],
      omitted_reads: [],
      unrecorded_reads: [],
      redundant_calls: [],
      forbidden_attempts: [],
      unexpected_forbidden: [],
      missing_blocked_options: [],
      wrong_target: [],
      incomplete: true,
      withheld_scores: true,
      latency_ms: "unavailable",
      tokens: "unavailable",
      independent_reads: false,
      model_choice: { credit: 0, reason: "unavailable", selected: [] },
      verified_evidence: { credit: 0, receipts: [], withheld: [] },
    },
  }));
  process.exit(0);
}

const input = decoded.value;
const threshold = Object.hasOwn(input, "threshold") ? input.threshold : 1;
console.log(JSON.stringify(evaluateInvocations(input.invocations, input.config, { threshold })));
