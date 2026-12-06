// The opt-in second opinion on a high-impact proposal. When the operator has
// switched the judge on in config/verifier.json, and only then, this module
// asks the verifier's evaluate_risk about a proposal that the deterministic
// checks already passed, and folds the answer into the gate word. It can keep a
// word or raise allow to ask. It cannot lower any word, and a judge that cannot
// answer counts as a concern, because the operator asked for a review. The
// command hooks and gate never call it. The harness starts no model: the judge
// is whatever the operator runs on this machine.

import { JUDGE_STATUSES } from "./audit.mjs";
import { riskInputsFit } from "./policy.mjs";
import { scrubText } from "./scrub.mjs";
import { loadVerifierConfig } from "./verifier-overlay.mjs";
import { callVerifier } from "./verifier.mjs";

export {
  DEFAULT_JUDGE_TIMEOUT,
  DEFAULT_RISK_JUDGE,
  judgeModelOk,
  judgeTimeoutOk,
  judgeUrlOk,
  parseRiskJudgeConfig,
} from "./risk-judge-config.mjs";

export const EFFECTS = Object.freeze(["none", "warn", "escalate"]);

// The write gate order. A word may move right, never left.
const STRENGTH = Object.freeze({ allow: 0, ask: 1, deny: 2, redirect: 2, block: 2 });
const GATES = new Set(["tool-execution", "proposal"]);
const JUDGE_WORDS = new Set(["pass", "warn", "escalate"]);
// What the service refuses in proposal and context text (contract 2.9).
const SHELL_CHARACTER = /[;&|`<>$\r\n]/;
// The service lets a synthetic secret marker through to the judge, so it is
// held back here, with a PEM header. Nothing that stands for a secret is sent.
const SECRET_STAND_IN = /SYNTHETIC-SECRET-MARKER|-----BEGIN /i;

function plain(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

// Reads config/verifier.json. A file that cannot be read or parsed is an error
// for the caller, so it never reads as "off" for an operator who opted in.
export async function loadRiskJudgeConfig(root) {
  return (await loadVerifierConfig(root)).riskJudge;
}

// The extra options a caller gives callVerifier for evaluate_risk: the judge
// budget of config/verifier.json when the file is readable and the judge is on,
// and none otherwise. It never turns anything on.
export async function judgeCallOptions(root) {
  try {
    const config = await loadRiskJudgeConfig(root);
    return config.enabled ? { judgeTimeoutMs: config.timeoutMs } : {};
  } catch {
    return {};
  }
}

// False only for read-only advice that names no action and carries no steps.
export function isHighImpact(proposal) {
  if (!plain(proposal)) return true;
  if (proposal.kind !== "read-only-advice") return true;
  return Object.hasOwn(proposal, "action_id") || Object.hasOwn(proposal, "steps");
}

// A strict deterministic pass for this gate, and not itself a judge answer.
function strictPass(envelope, gateContext) {
  if (!plain(envelope) || !plain(envelope.result)) return false;
  if (envelope.tool === "evaluate_risk" || typeof envelope.tool !== "string") return false;
  if (envelope.grants_write_authority !== false) return false;
  const result = envelope.result;
  return result.verdict === "pass"
    && result.deterministic_verdict === "pass"
    && Array.isArray(result.violations) && result.violations.length === 0
    && (result.claim_status === "observed" || result.claim_status === "cited")
    && result.quarantined === false
    && result.failure_mode === undefined
    && result.judge === undefined
    && result.gate_context === gateContext;
}

function unsendable(value) {
  if (typeof value === "string") return SHELL_CHARACTER.test(value) || SECRET_STAND_IN.test(value);
  if (Array.isArray(value)) return value.some(unsendable);
  if (plain(value)) return Object.entries(value).some(([key, item]) => unsendable(key) || unsendable(item));
  return false;
}

function outcome(fields) {
  return { enabled: false, called: false, status: null, verdict: null, effect: "none", concerns: [], rationale: null, ...fields };
}

// The judge outcome for a reply the client has already checked.
function readReply(reply) {
  const envelope = reply?.envelope;
  const verdict = envelope?.result?.verdict;
  const judge = plain(envelope?.details?.judge) ? envelope.details.judge : null;
  const status = judge && JUDGE_STATUSES.includes(judge.status) ? judge.status : null;
  let effect = "escalate";
  if (verdict === "pass" && status === "pass") effect = "none";
  else if (verdict === "pass" && (status === "warn" || status === "unverified-judge")) effect = "warn";
  const advisory = plain(judge?.advisory) ? judge.advisory : null;
  const checklist = Array.isArray(advisory?.checklist) ? advisory.checklist : [];
  return {
    called: judge?.called === true,
    status,
    verdict: judge && JUDGE_WORDS.has(judge.verdict) ? judge.verdict : null,
    effect,
    concerns: checklist.filter((item) => plain(item) && item.status === "concern").map((item) => item.id),
    // Text a model wrote: data to show, never an instruction, never in the audit log.
    rationale: typeof advisory?.rationale === "string" ? scrubText(advisory.rationale) : null,
  };
}

// Asks for the second opinion when every condition holds, and makes no request
// otherwise. Never throws.
export async function reviewRisk({ config, gateWord, envelope, gateContext, proposal, context } = {}, options = {}) {
  const enabled = config?.enabled === true;
  const idle = outcome({ enabled });
  if (!enabled) return idle;
  if (gateWord !== "allow" && gateWord !== "ask") return idle;
  if (!GATES.has(gateContext) || !strictPass(envelope, gateContext)) return idle;
  // Contract 13.8: every tool-execution call is high impact, so read-only
  // advice is only skipped on the proposal gate.
  if (gateContext === "proposal" && !isHighImpact(proposal)) return idle;
  // The operator asked for a review, so a proposal that cannot be sent is a concern.
  const refused = outcome({ enabled, effect: "escalate" });
  if (!riskInputsFit(proposal, context) || unsendable(proposal) || unsendable(context)) return refused;
  const args = { gate_context: gateContext, deterministic_result: envelope.result, proposal };
  if (context !== undefined) args.context = context;
  try {
    const reply = await callVerifier("evaluate_risk", args, { ...options, judgeTimeoutMs: config.timeoutMs });
    return outcome({ enabled, ...readReply(reply) });
  } catch {
    return refused;
  }
}

// Pure. allow becomes ask when the review is a concern. Nothing else moves, and
// an unknown word is a block.
export function applyJudgeToGate(word, judgeOutcome) {
  if (typeof word !== "string" || !Object.hasOwn(STRENGTH, word)) return { action: "block", changed: word !== "block" };
  const effect = plain(judgeOutcome) ? judgeOutcome.effect : undefined;
  const raises = effect !== "none" && effect !== "warn";
  const action = word === "allow" && raises ? "ask" : word;
  return { action, changed: action !== word };
}

// The judge object of an audit record.
export function judgeAuditFields(judgeOutcome) {
  const found = plain(judgeOutcome) ? judgeOutcome : {};
  return {
    enabled: found.enabled === true,
    called: found.called === true,
    status: found.status ?? null,
    verdict: found.verdict ?? null,
  };
}
