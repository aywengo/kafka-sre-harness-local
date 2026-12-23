// Loopback client for kafka-sre-verifier-mcp. The service is not copied into
// this repo. All eight tools speak wire contract v1 at VERIFIER_COMMIT: five
// checks, two read-only knowledge-base lookups, and evaluate_risk, an optional
// secondary review that can only keep or raise a verdict. A reply is trusted only
// when the HTTP status is 200 and the body is the shared envelope: an explicit
// verdict, violation codes, a claim status, and the pinned ontology. Anything
// else fails closed. unverified is a claim status, never a verdict. Only a
// pass on tool-execution may run. A lookup never runs anything: it answers
// with records that are untrusted data.

// Commit of kafka-sre-verifier-mcp that serves the two lookup tools,
// evaluate_risk, and the ontology 0.4.0 outcomes: precondition-failed,
// approval-required, the R4 and R5 workload redirects and the Kafka cluster
// binding. docs/verifier.md names this same commit.
export const VERIFIER_COMMIT = "9e03b0069d5fb3f791147c8a3d3d2d2713949e93";

import { callWithClassifiedRetry, classifyFailure, classifyThrown, FAILURE_CLASS } from "./failure-classifier.mjs";
import { ONTOLOGY_PIN, isOntologyLine } from "./ontology-pin.mjs";
import { canonicalArgumentError, decodeStrictJson } from "./verifier-input.mjs";

export const DEFAULT_VERIFIER_URL = "http://127.0.0.1:8765";
export const DEFAULT_TIMEOUT_MS = 3000;
export const MAX_BODY_BYTES = 262144;
// A lookup page can hold 50 records of 2000 characters of text each, and the
// service writes UTF-8 without escaping. A real page of 50 wide-character
// records was 318055 bytes, which is over the default cap.
export const MAX_LOOKUP_BODY_BYTES = 1048576;
// The service gives evaluate_risk its own deadline plus the judge timeout, so
// the client waits for both. The judge budget is set by the caller, never read
// from the environment.
export const DEFAULT_JUDGE_TIMEOUT_MS = 2000;

export const VERIFIER_TOOLS = Object.freeze([
  "check_action",
  "plan_diagnostics",
  "check_config",
  "check_manifest",
  "check_command",
  "lookup_fact_frames",
  "lookup_kb",
  "evaluate_risk",
]);

const TOOL_SET = new Set(VERIFIER_TOOLS);
const LOOKUP_SET = new Set(["lookup_fact_frames", "lookup_kb"]);
const EVALUATE_RISK = "evaluate_risk";
// The only verdict order the service uses: a verdict can be raised, never lowered.
const VERDICT_RANK = Object.freeze({ pass: 0, escalate: 1, repair: 2, block: 3 });

// A lookup, like plan_diagnostics, answers for a proposal and never for a run.
function isProposalTool(tool) {
  return tool === "plan_diagnostics" || LOOKUP_SET.has(tool);
}

function bodyLimit(tool) {
  return LOOKUP_SET.has(tool) ? MAX_LOOKUP_BODY_BYTES : MAX_BODY_BYTES;
}

// True when value is a relative path with no way out of its folder: no leading
// slash or backslash, no ~ start, no drive prefix, no URL scheme, no backslash,
// no control character, and no empty, "." or ".." component.
export function relativeSourcePath(value) {
  if (typeof value !== "string" || value === "") return false;
  if (/[\\\u0000-\u001f\u007f]/.test(value)) return false;
  if (value.startsWith("/") || value.startsWith("~")) return false;
  if (/^[A-Za-z][A-Za-z0-9+.-]*:/.test(value)) return false;
  return value.split("/").every((part) => part !== "" && part !== "." && part !== "..");
}

// An overlay record id looks like overlay:<path>#<n>, and its path part is
// tested as a source path. Any other id is a public bundle frame id, which is
// any string that is not a way out of a folder, and may hold a colon.
function recordIdOk(value) {
  if (typeof value !== "string" || value === "") return false;
  if (value.startsWith("overlay:")) {
    const rest = value.slice("overlay:".length);
    const hash = rest.indexOf("#");
    return relativeSourcePath(hash === -1 ? rest : rest.slice(0, hash));
  }
  if (/[\\\u0000-\u001f\u007f]/.test(value)) return false;
  if (value.startsWith("/") || value.startsWith("~")) return false;
  if (/^[A-Za-z]:[\\/]/.test(value) || /^[A-Za-z][A-Za-z0-9+.-]*:\/\//.test(value)) return false;
  return !value.split("/").includes("..");
}

function recordsProblem(records) {
  if (!Array.isArray(records)) return "malformed";
  for (const record of records) {
    if (!record || typeof record !== "object" || Array.isArray(record)) return "malformed";
    if (!recordIdOk(record.id)) return "malformed";
    if (record.source !== undefined) {
      if (!record.source || typeof record.source !== "object" || Array.isArray(record.source)) return "malformed";
      if (!relativeSourcePath(record.source.path)) return "malformed";
    }
  }
  return null;
}

export function routeFor(tool) {
  if (!TOOL_SET.has(tool)) return null;
  return `/v1/${tool.replaceAll("_", "-")}`;
}

export const CATEGORY = /^ksre:violation-category\/[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*$/;
export const RULE = /^(?:ksre:[A-Za-z0-9][A-Za-z0-9_./:-]{0,200}|verifier:rule\/[a-z0-9][a-z0-9-]{0,80})$/;
const VERDICTS = new Set(["pass", "repair", "block", "escalate"]);
const CLAIMS = new Set(["observed", "cited", "unverified"]);
const FAILURES = new Set(["unknown-schema-or-version", "malformed-reply", "timeout"]);
const MARKER = /SYNTHETIC-SECRET-MARKER-[A-Za-z0-9]+/;

export const STATIC = {
  "evaluation-error": "The verifier reply could not be read.",
  "evaluation-timeout": "The verifier did not answer in time.",
  "verifier-unreachable": "The verifier could not be reached.",
  "ontology-version-mismatch": "The verifier ontology is not the pinned 0.4.x commit.",
  "stale-service": "The verifier that answered is not the configured pin.",
  "bundle-digest-mismatch": "The verifier bundle digest is not the pinned digest.",
  "credential-in-arguments": "Credential-shaped material was not sent to the verifier.",
  "unknown-tool": "The verifier has no such tool.",
  "server-dry-run": "Server dry-run is not used. The check stays offline.",
  "unrendered-manifest": "A directory manifest cannot be checked offline.",
  "manifest-unreadable": "A manifest named by the command could not be checked.",
  "config-unreadable": "A config snippet could not be checked.",
};

const FAILURE_KIND = {
  malformed: { failureMode: "malformed-reply", rule: "evaluation-error", category: "ksre:violation-category/verifier-failure" },
  timeout: { failureMode: "timeout", rule: "evaluation-timeout", category: "ksre:violation-category/verifier-failure" },
  unreachable: { failureMode: "timeout", rule: "verifier-unreachable", category: "ksre:violation-category/verifier-failure" },
  version: { failureMode: "unknown-schema-or-version", rule: "ontology-version-mismatch", category: "ksre:violation-category/unknown-schema-or-version" },
  stale: { failureMode: "unknown-schema-or-version", rule: "stale-service", category: "ksre:violation-category/unknown-schema-or-version" },
  digest: { failureMode: "unknown-schema-or-version", rule: "bundle-digest-mismatch", category: "ksre:violation-category/unknown-schema-or-version" },
};

function violation(category, rule, message) {
  return { code: category, category, rule, message };
}

// A reply this process builds when the service cannot be trusted. The words
// are fixed. Nothing from the request is copied in.
export function failClosed(tool, gateContext, kind) {
  const spec = FAILURE_KIND[kind] ?? FAILURE_KIND.malformed;
  const proposal = gateContext === "proposal";
  const verdict = proposal ? "repair" : "block";
  const quarantined = proposal && (spec.failureMode === "timeout" || spec.failureMode === "malformed-reply");
  const rule = spec.rule.startsWith("ksre:") ? spec.rule : `verifier:rule/${spec.rule}`;
  return envelope(tool, {
    gate_context: proposal ? "proposal" : "tool-execution",
    deterministic_verdict: verdict,
    verdict,
    violations: [violation(spec.category, rule, STATIC[spec.rule] ?? STATIC["evaluation-error"])],
    claim_status: "unverified",
    quarantined,
    failure_mode: spec.failureMode,
  });
}

export function credentialEnvelope(tool, gateContext) {
  const proposal = gateContext === "proposal";
  const rule = "ksre:forbidden-operation/credential-in-arguments";
  const message = STATIC["credential-in-arguments"];
  return envelope(TOOL_SET.has(tool) ? tool : "check_command", {
    gate_context: proposal ? "proposal" : "tool-execution",
    deterministic_verdict: "block",
    verdict: "block",
    violations: [
      violation("ksre:violation-category/forbidden-operation", rule, message),
      violation("ksre:violation-category/secret-exposure", rule, message),
    ],
    claim_status: "unverified",
    quarantined: false,
  });
}

export function localRefusal(tool, gateContext, ruleName, category) {
  const proposal = gateContext === "proposal";
  return envelope(tool, {
    gate_context: proposal ? "proposal" : "tool-execution",
    deterministic_verdict: "block",
    verdict: "block",
    violations: [violation(category, `verifier:rule/${ruleName}`, STATIC[ruleName] ?? STATIC["evaluation-error"])],
    claim_status: "unverified",
    quarantined: false,
  });
}

export function unknownToolEnvelope() {
  return envelope("unknown", {
    gate_context: "tool-execution",
    deterministic_verdict: "block",
    verdict: "block",
    violations: [violation("ksre:violation-category/missing-precondition", "verifier:rule/unknown-tool", STATIC["unknown-tool"])],
    claim_status: "unverified",
    quarantined: false,
  });
}

export function passEnvelope(tool, gateContext = "tool-execution") {
  const proposal = isProposalTool(tool) || gateContext === "proposal";
  return envelope(tool, {
    gate_context: proposal ? "proposal" : "tool-execution",
    deterministic_verdict: "pass",
    verdict: "pass",
    violations: [],
    claim_status: isProposalTool(tool) ? "cited" : "observed",
    quarantined: false,
  });
}

function envelope(tool, result) {
  return {
    api_version: "1",
    tool,
    result: {
      contract_version: ONTOLOGY_PIN.version,
      bundle_digest: ONTOLOGY_PIN.bundle_digest,
      ...result,
    },
    details: {},
    ontology: { ...ONTOLOGY_PIN },
    grants_write_authority: false,
  };
}

export const MISSING_PRECONDITION_CODE = "ksre:violation-category/missing-precondition";
export const PRECONDITION_FAILED_CODE = "ksre:violation-category/precondition-failed";
export const APPROVAL_REQUIRED_CODE = "ksre:violation-category/approval-required";

// True when details is what the pinned service writes beside approval-required
// and nothing else (preconditions_stage.py and check_action.output.json at the
// pinned commit). The service reports an approval only when its own reading of
// the evidence is clean: no collector missing or stale, no precondition failed
// or unverified. Ownership was cleared one stage earlier, so its member is
// there and null: an ownership object belongs to an ownership violation. Each
// member is required by the published schema, so a missing one is not clean
// either. "Every deterministic precondition passed" is said only for this shape.
export function cleanApprovalDetails(details) {
  if (!details || typeof details !== "object" || Array.isArray(details)) return false;
  return details.requires_human_approval === true
    && Array.isArray(details.missing_collectors) && details.missing_collectors.length === 0
    && Array.isArray(details.stale_collectors) && details.stale_collectors.length === 0
    && details.failed_precondition_count === 0
    && details.unverified_precondition_count === 0
    && Object.hasOwn(details, "ownership") && details.ownership === null;
}

// What kind of refusal a failing check is, read from the shape of the
// verifier's own answer and from nothing else. check is a review summary
// ({ verdict, codes, claimStatus, failureMode, envelope }); envelope is given
// apart when the summary does not carry one.
//   observed-failure   a precondition was evaluated and failed; nothing is missing
//   mixed              an observed failure beside missing or unverified evidence;
//                      the ontology aggregate claim is unverified
//   approval-required  every deterministic precondition passed and only a
//                      person's approval is outstanding (verdict escalate)
//   other              anything else, a plain missing precondition included
// It is wording only. It never makes a check pass, retryable, selectable or
// runnable: those read the verdict. details is not checked by the envelope
// rules for every tool, so approval-required is said only when the verdict, the
// one code, the claim and a clean details object (cleanApprovalDetails) all agree.
export function evidenceOutcome(check, envelope = check?.envelope) {
  if (!check || typeof check !== "object" || check.failureMode) return "other";
  const failureMode = envelope?.result?.failure_mode;
  if (failureMode !== undefined && failureMode !== null) return "other";
  const codes = Array.isArray(check.codes) ? check.codes : [];
  const claim = check.claimStatus;
  const failed = codes.includes(PRECONDITION_FAILED_CODE);
  const missing = codes.includes(MISSING_PRECONDITION_CODE);
  if (
    check.verdict === "escalate"
    && claim === "observed"
    && codes.length === 1
    && codes[0] === APPROVAL_REQUIRED_CODE
    && cleanApprovalDetails(envelope?.details)
  ) return "approval-required";
  if (check.verdict !== "repair" && check.verdict !== "block") return "other";
  if (failed && missing && claim === "unverified") return "mixed";
  if (failed && !missing && claim === "observed" && codes.every((code) => code === PRECONDITION_FAILED_CODE)) return "observed-failure";
  return "other";
}

const OUTCOME_SENTENCE = {
  "observed-failure": "A precondition was evaluated from observed evidence and does not hold. No read-only check is missing.",
  mixed: "A precondition was evaluated from observed evidence and does not hold, and other evidence is missing, so the result as a whole is unverified.",
  "approval-required": "Every deterministic precondition passed. Explicit human approval is required, and nothing runs automatically.",
};

// The fixed sentence for an observed precondition failure, mixed evidence or
// an outstanding human approval, or "" for anything else.
export function outcomeSentence(check, envelope = check?.envelope) {
  return OUTCOME_SENTENCE[evidenceOutcome(check, envelope)] ?? "";
}

export function formatVerifierReason(value) {
  const result = value?.result ?? {};
  const violations = Array.isArray(result.violations) ? result.violations : [];
  // One code and one rule for each violation, in the verifier's order, so a
  // mixed result keeps which rule belongs to which code.
  const codes = violations.length ? violations.map((item) => item.code).join(", ") : "(none)";
  const rules = violations.length ? violations.map((item) => item.rule).join(", ") : "(none)";
  const bits = [`Verifier verdict ${result.verdict}.`, `Claim status ${result.claim_status}.`];
  if (result.quarantined) bits.push("Quarantined.");
  bits.push(`Violation codes: ${codes}.`);
  bits.push(`Rules: ${rules}.`);
  const outcome = outcomeSentence(verdictOf(value), value);
  if (outcome) bits.push(outcome);
  // failure_mode stays inside the pinned set. A refused connection is still
  // "timeout" on the wire, and the sentence is what tells the two apart.
  if (violations.some((item) => item?.rule === "verifier:rule/verifier-unreachable")) bits.push("The verifier could not be reached.");
  else if (result.failure_mode) bits.push(`Failure mode ${result.failure_mode}.`);
  return bits.join(" ");
}

export function verdictOf(value) {
  const result = value?.result ?? {};
  return {
    verdict: result.verdict ?? null,
    codes: Array.isArray(result.violations) ? result.violations.map((item) => item.code) : [],
    rules: Array.isArray(result.violations) ? result.violations.map((item) => item.rule) : [],
    claimStatus: result.claim_status ?? null,
    quarantined: result.quarantined === true,
    failureMode: result.failure_mode ?? null,
  };
}

// Only a tool-execution pass runs. repair, block, escalate, and a pass that
// was computed for a proposal do not.
export function permitsExecution(value) {
  const result = value?.result;
  if (!result) return false;
  // A risk review keeps or raises a verdict. It is never a permit to run.
  if (value.tool === EVALUATE_RISK) return false;
  return result.verdict === "pass"
    && result.gate_context === "tool-execution"
    && result.claim_status !== "unverified"
    && result.quarantined === false
    && Array.isArray(result.violations)
    && result.violations.length === 0
    && result.failure_mode === undefined
    && value.grants_write_authority === false;
}

const RELEASE_TAG = /^v0\.4\.\d+$/;

// The two shapes a pin identity may take: an unreleased commit states a null
// release tag, and a release names a v0.4.x tag. Anything else is not an
// identity at all.
function identityShape(ontology) {
  if (ontology.pin_status === "unreleased-commit") {
    return Object.hasOwn(ontology, "release_tag") && ontology.release_tag === null;
  }
  if (ontology.pin_status === "release") {
    return typeof ontology.release_tag === "string" && RELEASE_TAG.test(ontology.release_tag);
  }
  return false;
}

// True when a well-formed identity is not the configured one.
function identityStale(ontology, pin) {
  return ontology.pin_status !== pin.pin_status || ontology.release_tag !== pin.release_tag;
}

// What the process that answered actually said it was. Null when the body had
// no ontology object. This is not the configured verifier pin: one ontology
// commit and digest can be published as an unreleased commit and later as a
// release, so pin_status and release_tag are the identity that distinguishes
// them. stale is true unless that identity is the configured one, whichever of
// the two the pin holds. pin is the configured pin; a test gives another one
// to show both kinds of pin are read the same way.
export function serviceIdentity(ontology, pin = ONTOLOGY_PIN) {
  if (!ontology || typeof ontology !== "object" || Array.isArray(ontology)) return null;
  const status = ontology.pin_status === "release" || ontology.pin_status === "unreleased-commit" ? ontology.pin_status : null;
  const tag = typeof ontology.release_tag === "string" && RELEASE_TAG.test(ontology.release_tag) ? ontology.release_tag : null;
  return { pin_status: status, release_tag: tag, stale: !identityShape(ontology) || identityStale(ontology, pin) };
}

// null when the ontology object of a reply is the configured pin. Otherwise
// "version", "digest" or "stale". The version line, the commit and the bundle
// digest are compared exactly, whichever kind of pin is configured.
export function pinProblem(ontology, pin = ONTOLOGY_PIN) {
  if (!ontology || typeof ontology !== "object" || Array.isArray(ontology)) return "version";
  if (ontology.package !== "ksre") return "version";
  // The identity names one version, the pinned one. The 0.4.x line is what a
  // result's contract_version may be on, and is not enough here: 0.4.1 beside
  // the 0.4.0 commit and digest is not the pin.
  if (!isOntologyLine(ontology.version) || ontology.version !== pin.version) return "version";
  if (ontology.git_commit !== pin.git_commit) return "version";
  if (ontology.bundle_digest !== pin.bundle_digest) return "digest";
  // The commit and the digest can be the same on an unreleased pin and on the
  // release cut from it. A decision is accepted only from the configured
  // identity. A well-formed identity that is the other one is a stale service,
  // not a match, and a malformed one is not this ontology line at all.
  if (!identityShape(ontology)) return "version";
  return identityStale(ontology, pin) ? "stale" : null;
}

function violationOk(item) {
  if (!item || typeof item !== "object" || Array.isArray(item)) return false;
  if (item.code !== item.category || !CATEGORY.test(item.code ?? "")) return false;
  if (typeof item.rule !== "string" || !RULE.test(item.rule)) return false;
  if (typeof item.message !== "string" || item.message.length > 500) return false;
  return true;
}

const JUDGE_STATUSES = new Set([
  "not-evaluated", "not-enabled", "deterministic-result-invalid", "not-reviewed",
  "pass", "warn", "escalate", "failed", "unverified-judge",
]);
const JUDGE_CALLED = new Set(["pass", "warn", "escalate", "failed", "unverified-judge"]);
const JUDGE_NOT_ENABLED = new Set(["not-evaluated", "not-enabled"]);
const JUDGE_IMPACTS = new Set(["high-impact", "read-only-advice", null]);
const JUDGE_WORDS = new Set(["pass", "warn", "escalate", null]);
const JUDGE_FAILURES = new Set(["timeout", "unreachable", "malformed-reply", null]);
const JUDGE_FAIL_SAFES = new Set(["escalate", "annotate", null]);
const JUDGE_ACTIONS = new Set(["annotate", "escalate"]);
const JUDGE_NOTE = /^[a-z][a-z0-9-]{0,63}$/;
const RUBRIC = ["missing-caveats", "ambiguous-blast-radius", "contradicts-telemetry", "missing-rollback", "scope-exceeds-request"];
const RUBRIC_STATUSES = new Set(["ok", "concern", "not-applicable"]);
const RATIONALE = /^[\x20-\x7e]{0,600}$/;
const JUDGE_MEMBERS = [
  "enabled", "status", "called", "impact", "verdict", "failure", "fail_safe", "requires_human_confirmation", "advisory",
];

function plainObject(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

function sameKeys(value, keys) {
  const found = Object.keys(value);
  return found.length === keys.length && keys.every((key) => Object.hasOwn(value, key));
}

function advisoryOk(advisory) {
  if (advisory === null) return true;
  if (!plainObject(advisory) || !sameKeys(advisory, ["rationale", "checklist"])) return false;
  if (advisory.rationale !== null && (typeof advisory.rationale !== "string" || !RATIONALE.test(advisory.rationale))) return false;
  const list = advisory.checklist;
  if (!Array.isArray(list) || list.length !== RUBRIC.length) return false;
  const seen = new Set();
  for (const item of list) {
    if (!plainObject(item) || !sameKeys(item, ["id", "status"])) return false;
    if (!RUBRIC.includes(item.id) || seen.has(item.id) || !RUBRIC_STATUSES.has(item.status)) return false;
    seen.add(item.id);
  }
  return true;
}

// details.judge is the closed object of the published output schema.
function judgeDetailsOk(judge, verdict) {
  if (!plainObject(judge) || !sameKeys(judge, JUDGE_MEMBERS)) return false;
  if (typeof judge.enabled !== "boolean" || typeof judge.called !== "boolean" || typeof judge.requires_human_confirmation !== "boolean") return false;
  if (!JUDGE_STATUSES.has(judge.status)) return false;
  if (!JUDGE_IMPACTS.has(judge.impact) || !JUDGE_WORDS.has(judge.verdict)) return false;
  if (!JUDGE_FAILURES.has(judge.failure) || !JUDGE_FAIL_SAFES.has(judge.fail_safe)) return false;
  if (judge.enabled === JUDGE_NOT_ENABLED.has(judge.status)) return false;
  if (judge.called !== JUDGE_CALLED.has(judge.status)) return false;
  if (judge.requires_human_confirmation !== (verdict === "escalate")) return false;
  return advisoryOk(judge.advisory);
}

// The weakest verdict a reply may carry: the strictest word the request's own
// deterministic_result already said, or null when it said none of the four.
function requestFloor(request) {
  const given = request?.deterministic_result;
  if (!plainObject(given)) return null;
  let floor = null;
  for (const word of [given.verdict, given.deterministic_verdict]) {
    if (typeof word === "string" && Object.hasOwn(VERDICT_RANK, word)) floor = Math.max(floor ?? 0, VERDICT_RANK[word]);
  }
  return floor;
}

// The envelope of evaluate_risk, which differs from the other tools: a
// secondary review may carry a judge member, may raise a pass to escalate, and
// may have no claim_status or quarantined. Everything it may carry is closed.
function evaluateRiskProblem(body, request) {
  if (!plainObject(body)) return "malformed";
  if (!sameKeys(body, ["api_version", "tool", "result", "details", "ontology", "grants_write_authority"])) return "malformed";
  if (body.api_version !== "1" || body.grants_write_authority !== false || body.tool !== EVALUATE_RISK) return "malformed";
  if (!plainObject(body.details) || !sameKeys(body.details, ["judge"])) return "malformed";
  const pin = pinProblem(body.ontology);
  if (pin) return pin;
  const result = body.result;
  if (!plainObject(result)) return "malformed";
  if (!isOntologyLine(result.contract_version)) return "version";
  if (result.bundle_digest !== ONTOLOGY_PIN.bundle_digest) return "digest";
  if (!VERDICTS.has(result.verdict) || !VERDICTS.has(result.deterministic_verdict)) return "malformed";
  if (result.gate_context !== "tool-execution" && result.gate_context !== "proposal") return "malformed";
  if (result.gate_context !== request?.gate_context) return "malformed";
  if (!Array.isArray(result.violations) || !result.violations.every(violationOk)) return "malformed";
  if (result.failure_mode !== undefined && !FAILURES.has(result.failure_mode)) return "malformed";
  if (result.claim_status !== undefined && !CLAIMS.has(result.claim_status)) return "malformed";
  if (result.quarantined !== undefined && typeof result.quarantined !== "boolean") return "malformed";
  // The judge member: only when it acted, and only an annotation or a raise.
  const judge = result.judge;
  if (judge !== undefined) {
    if (!plainObject(judge) || !sameKeys(judge, ["action", "note"])) return "malformed";
    if (!JUDGE_ACTIONS.has(judge.action) || typeof judge.note !== "string" || !JUDGE_NOTE.test(judge.note)) return "malformed";
  }
  // The deterministic verdict and the verdict agree, except when the judge
  // raised a pass to escalate, which is the only time they may differ.
  if (judge?.action === "escalate") {
    if (result.deterministic_verdict !== "pass" || result.verdict !== "escalate") return "malformed";
  } else if (result.deterministic_verdict !== result.verdict) {
    return "malformed";
  }
  if (result.verdict === "pass") {
    if (result.violations.length !== 0 || result.claim_status === "unverified" || result.quarantined === true || result.failure_mode) return "malformed";
  }
  if (result.verdict === "escalate" && result.claim_status === "unverified") return "malformed";
  if (result.quarantined === true) {
    if (result.gate_context !== "proposal" || result.claim_status !== "unverified") return "malformed";
  }
  if (result.failure_mode && result.claim_status !== "unverified") return "malformed";
  if (!judgeDetailsOk(body.details.judge, result.verdict)) return "malformed";
  // Never lower: a reply weaker than the verdict it was given is not trusted.
  const floor = requestFloor(request);
  if (floor !== null && VERDICT_RANK[result.verdict] < floor) return "malformed";
  return null;
}

// null when the envelope can be trusted. Otherwise a fail-closed kind. The
// request is read only for evaluate_risk, whose reply is held to it.
export function envelopeProblem(tool, gateContext, body, request) {
  if (tool === EVALUATE_RISK) return evaluateRiskProblem(body, { ...request, gate_context: gateContext });
  if (!body || typeof body !== "object" || Array.isArray(body)) return "malformed";
  if (body.api_version !== "1" || body.grants_write_authority !== false) return "malformed";
  if (typeof body.tool !== "string") return "malformed";
  const unknown = body.tool === "unknown";
  if (!unknown && body.tool !== tool) return "malformed";
  if (body.details !== undefined && (!body.details || typeof body.details !== "object" || Array.isArray(body.details))) return "malformed";
  const pin = pinProblem(body.ontology);
  if (pin) return pin;
  const result = body.result;
  if (!result || typeof result !== "object" || Array.isArray(result)) return "malformed";
  if (!isOntologyLine(result.contract_version)) return "version";
  if (result.bundle_digest !== ONTOLOGY_PIN.bundle_digest) return "digest";
  if (!VERDICTS.has(result.verdict) || result.deterministic_verdict !== result.verdict) return "malformed";
  if (!CLAIMS.has(result.claim_status)) return "malformed";
  const expectedGate = isProposalTool(tool) ? "proposal" : gateContext;
  if (result.gate_context !== "tool-execution" && result.gate_context !== "proposal") return "malformed";
  if (!unknown && result.gate_context !== expectedGate) return "malformed";
  if (!Array.isArray(result.violations) || !result.violations.every(violationOk)) return "malformed";
  if (result.failure_mode !== undefined && !FAILURES.has(result.failure_mode)) return "malformed";
  if (typeof result.quarantined !== "boolean") return "malformed";
  if (result.verdict === "pass") {
    if (result.violations.length !== 0 || result.claim_status === "unverified" || result.quarantined || result.failure_mode) return "malformed";
  }
  if (result.quarantined) {
    if (result.gate_context !== "proposal" || result.claim_status !== "unverified" || result.verdict === "pass") return "malformed";
  }
  if (result.failure_mode && (result.verdict === "pass" || result.claim_status !== "unverified")) return "malformed";
  if (unknown && result.verdict !== "block") return "malformed";
  // escalate says the deterministic checks hold, so it never rests on
  // unverified evidence. The service rejects that pair and so does this client.
  if (result.verdict === "escalate" && result.claim_status === "unverified") return "malformed";
  // approval-required is one exact outcome of check_action: the only
  // violation, verdict escalate, claim observed, and
  // details.requires_human_approval true. The flag is true for that outcome
  // and for no other. Any other mix is not a reply of the pinned service.
  const approval = result.violations.some((item) => item.code === APPROVAL_REQUIRED_CODE);
  const flagged = body.details?.requires_human_approval === true;
  if (approval) {
    if (tool !== "check_action" || unknown) return "malformed";
    if (result.verdict !== "escalate" || result.claim_status !== "observed" || result.violations.length !== 1 || !flagged) return "malformed";
    // The rest of details must not contradict it: a failed or unverified
    // precondition, a missing or stale collector, a missing count or list, or
    // an ownership object beside an approval is not a reply of the pinned service.
    if (!cleanApprovalDetails(body.details)) return "malformed";
  } else if (tool === "check_action" && flagged) {
    return "malformed";
  }
  // A lookup no-hit (repair, unverified, kb-no-match or kb-not-loaded) is a
  // valid envelope. Only the records are checked here.
  // A lookup that passes has found a record, so its claim is cited.
  if (LOOKUP_SET.has(tool) && result.verdict === "pass" && result.claim_status !== "cited") return "malformed";
  if (LOOKUP_SET.has(tool) && body.details?.records !== undefined) return recordsProblem(body.details.records);
  return null;
}

function walkStrings(value, visit) {
  if (typeof value === "string") {
    visit(value);
    return;
  }
  if (Array.isArray(value)) {
    for (const item of value) walkStrings(item, visit);
    return;
  }
  if (value && typeof value === "object") {
    for (const [key, item] of Object.entries(value)) {
      visit(key);
      walkStrings(item, visit);
    }
  }
}

const SENSITIVE_PART = /passphrase|password|passwd|pwd|secretkey|secretaccesskey|accesskey|privatekey|tlskey|apikey|token|clientsecret|credential|jaasconfig|keystorepass|truststorepass|secretvalue|cookie/;
const SENSITIVE_EXACT = new Set(["secret", "authorization", "pass", "bearer", "auth"]);

function normalKey(key) {
  return key.toLowerCase().replace(/[\s\-_.:]/g, "");
}

function nonEmpty(value) {
  return !(value === null || value === false || value === true || value === "" || (typeof value === "object" && value && Object.keys(value).length === 0));
}

function sensitiveKey(key) {
  const normalised = normalKey(key);
  return SENSITIVE_PART.test(normalised) || SENSITIVE_EXACT.has(normalised) || String(key).toLowerCase().endsWith(".key");
}

// A manifest arrives as text. The same key names that refuse an object refuse
// a YAML or JSON line, so a token value is not posted and not kept in a reply.
// Single-quoted pairs and a quoted key with an unquoted value count too.
export function serializedCredential(text) {
  const patterns = [
    /"([^"\\\n]{1,100})"\s*:\s*"([^"\n]*)"/g,
    /['"]([^"'\\\n]{1,100})['"]\s*:\s*['"]([^"'\n]*)['"]/g,
    /['"]([^"'\\\n]{1,100})['"]\s*:\s*([^"'\s,}\n#][^,}\n]*)/g,
    /(?:^|\n)[ \t]*([A-Za-z][A-Za-z0-9_.:-]{0,100})[ \t]*:[ \t]*([^\s,}\n#][^\n,}]*)/g,
    /[{,]\s*([A-Za-z][A-Za-z0-9_.:-]{0,100})\s*:\s*([^\s,}\n#][^,}\n]*)/g,
  ];
  for (const pattern of patterns) {
    for (const match of text.matchAll(pattern)) {
      const value = match[2].trim().replace(/^["']|["']$/g, "");
      if (!value || value === "~" || value === "null") continue;
      if (sensitiveKey(match[1])) return true;
    }
  }
  return false;
}

// The same shapes the verifier refuses, caught here so a secret is not sent
// and cannot come back in an error line.
export function holdsCredential(value) {
  let found = false;
  const scan = (node) => {
    if (found || node === null || node === undefined) return;
    if (typeof node === "string") {
      if (/PRIVATE KEY-----/i.test(node)) found = true;
      else if (/password\s*[:=]\s*\S/i.test(node)) found = true;
      else if (/bearer\s+[A-Za-z0-9+/=._~-]{16,}/i.test(node)) found = true;
      else if (/basic\s+[A-Za-z0-9+/=._~-]{16,}/i.test(node)) found = true;
      else if (/eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}/.test(node)) found = true;
      else if (/:\/\/[^/\s:@]+:[^/\s@]+@/.test(node)) found = true;
      else if (/kind["']?\s*:\s*["']?secret\b/i.test(node) && /stringData|\bdata\b/i.test(node)) found = true;
      else if (serializedCredential(node)) found = true;
      return;
    }
    if (Array.isArray(node)) {
      for (const item of node) scan(item);
      return;
    }
    if (typeof node !== "object") return;
    const kind = typeof node.kind === "string" ? node.kind.split("/").pop() : "";
    if (/^(secret|secrets)$/i.test(kind)) {
      const data = node.data ?? node.stringData;
      if (nonEmpty(data)) found = true;
    }
    for (const [key, item] of Object.entries(node)) {
      const normalised = normalKey(key);
      if ((SENSITIVE_PART.test(normalised) || SENSITIVE_EXACT.has(normalised) || key.toLowerCase().endsWith(".key")) && nonEmpty(item)) found = true;
      scan(item);
    }
  };
  scan(value);
  return found;
}

function leaks(request, body, echoes = true) {
  const text = JSON.stringify(body);
  if (MARKER.test(text) || /PRIVATE KEY-----/i.test(text)) return true;
  // A lookup reply quotes stored text, which may repeat words of the query.
  if (!echoes) return false;
  const needles = [];
  walkStrings(request, (value) => {
    if (MARKER.test(value)) needles.push(value);
    if (value.length >= 24 && /\s/.test(value)) needles.push(value);
  });
  return needles.some((needle) => needle && text.includes(needle));
}

function scrubMessages(body) {
  const copy = structuredClone(body);
  if (Array.isArray(copy.result?.violations)) {
    for (const item of copy.result.violations) {
      if (typeof item.message === "string" && (MARKER.test(item.message) || /PRIVATE KEY-----/i.test(item.message) || /password\s*[:=]\s*\S/i.test(item.message))) {
        item.message = "omitted";
      }
    }
  }
  return copy;
}

// What a reply may not repeat. evaluate_risk hands deterministic_result back
// by contract, so only the proposal and the context are echo sources for it.
function echoSource(tool, request) {
  if (tool !== EVALUATE_RISK) return request;
  return { proposal: request?.proposal, context: request?.context };
}

export function settleReply(tool, gateContext, body, request) {
  if (leaks(echoSource(tool, request), body, !LOOKUP_SET.has(tool))) return failClosed(tool, gateContext, "malformed");
  const problem = envelopeProblem(tool, gateContext, body, request);
  if (problem) return failClosed(tool, gateContext, problem);
  return scrubMessages(body);
}

function loopback(raw) {
  let url;
  try {
    url = new URL(raw);
  } catch {
    return null;
  }
  if (url.username || url.password || url.protocol !== "http:") return null;
  if (url.pathname && url.pathname !== "/") return null;
  const host = url.hostname.startsWith("[") && url.hostname.endsWith("]") ? url.hostname.slice(1, -1) : url.hostname;
  if (host !== "127.0.0.1" && host !== "localhost" && host !== "::1") return null;
  return url;
}

export function resolveVerifierUrl(options = {}) {
  const raw = options.baseUrl ?? process.env.KAFKA_SRE_VERIFIER_URL ?? "";
  const text = String(raw).trim() || DEFAULT_VERIFIER_URL;
  return loopback(text);
}

export function resolveTimeout(options = {}) {
  const raw = options.timeoutMs ?? process.env.KAFKA_SRE_VERIFIER_TIMEOUT_MS;
  if (raw === undefined || raw === "") return DEFAULT_TIMEOUT_MS;
  const number = Number(raw);
  if (!Number.isInteger(number) || number < 50 || number > 30000) return null;
  return number;
}

// The judge budget added to the timeout of evaluate_risk. A caller sets it with
// options.judgeTimeoutMs, an integer from 50 to 30000.
export function resolveJudgeTimeout(options = {}) {
  const raw = options.judgeTimeoutMs;
  if (Number.isInteger(raw) && raw >= 50 && raw <= 30000) return raw;
  return DEFAULT_JUDGE_TIMEOUT_MS;
}

function requestBody(tool, args, gateContext, options = {}) {
  // Strict MCP ingress rejects a conflicting pin or a legacy alias before any
  // rewrite. The legacy adapter still drops a caller-supplied pin and still
  // rewrites argv, a string manifest, and kind, including the topic default.
  if (options.strict === true) {
    const conflict = canonicalArgumentError(args, {
      version: ONTOLOGY_PIN.version,
      bundleDigest: ONTOLOGY_PIN.bundle_digest,
    });
    if (conflict) return null;
  }
  const source = args && typeof args === "object" && !Array.isArray(args) ? { ...args } : {};
  if (options.strict !== true) {
    delete source.api_version;
    delete source.expected_ontology_version;
    delete source.expected_bundle_digest;
    if (tool === "check_command") {
      if (source.command === undefined && source.argv !== undefined) source.command = source.argv;
      delete source.argv;
    }
    if (tool === "check_manifest" && source.manifest_yaml === undefined && typeof source.manifest === "string") {
      source.manifest_yaml = source.manifest;
      delete source.manifest;
    }
    if (tool === "check_config") {
      if (source.scope === undefined && typeof source.kind === "string") source.scope = source.kind;
      delete source.kind;
      if (source.scope === undefined) source.scope = "topic";
    }
  }
  const body = {
    ...source,
    api_version: "1",
    expected_ontology_version: ONTOLOGY_PIN.version,
    expected_bundle_digest: ONTOLOGY_PIN.bundle_digest,
  };
  // The lookup schemas have no gate_context and no context member, and the
  // service refuses a request with a member its schema does not name.
  if (isProposalTool(tool)) {
    delete body.gate_context;
    if (LOOKUP_SET.has(tool)) delete body.context;
  } else {
    body.gate_context = gateContext;
  }
  return body;
}

function isTimeout(error) {
  return error?.name === "TimeoutError" || error?.name === "AbortError";
}

// When the request carries a deterministic_result that said block, no
// envelope of this process or of the service may be weaker, on either gate.
// Only verdict and deterministic_verdict change, as the service does.
function blockFloor(args, reply) {
  const given = args?.deterministic_result;
  if (!plainObject(given) || (given.verdict !== "block" && given.deterministic_verdict !== "block")) return reply;
  const result = reply.envelope?.result;
  if (!plainObject(result) || (result.verdict === "block" && result.deterministic_verdict === "block")) return reply;
  const envelope = structuredClone(reply.envelope);
  envelope.result.verdict = "block";
  envelope.result.deterministic_verdict = "block";
  return { ...reply, envelope };
}

export async function callVerifier(tool, args, options = {}) {
  const reply = await callOnce(tool, args, options);
  return tool === EVALUATE_RISK ? blockFloor(args, reply) : reply;
}

async function callOnce(tool, args, options) {
  // evaluate_risk has no default gate. Only the two exact words are sent.
  const explicitGate = args && (args.gate_context === "proposal" || args.gate_context === "tool-execution");
  const gateContext = isProposalTool(tool)
    ? "proposal"
    : (args && args.gate_context === "proposal" ? "proposal" : "tool-execution");
  if (!TOOL_SET.has(tool)) return { envelope: unknownToolEnvelope(), sent: false };
  if (tool === EVALUATE_RISK && !explicitGate) return { envelope: failClosed(tool, "tool-execution", "malformed"), sent: false };
  if (holdsCredential(args)) return { envelope: credentialEnvelope(tool, gateContext), sent: false };
  const base = resolveVerifierUrl(options);
  const baseTimeout = resolveTimeout(options);
  const timeout = baseTimeout !== null && tool === EVALUATE_RISK ? baseTimeout + resolveJudgeTimeout(options) : baseTimeout;
  if (!base || timeout === null) return { envelope: failClosed(tool, gateContext, "malformed"), sent: false };
  const body = requestBody(tool, args, gateContext, options);
  if (!body) return { envelope: failClosed(tool, gateContext, "malformed"), sent: false };
  const payload = JSON.stringify(body);
  if (Buffer.byteLength(payload) > MAX_BODY_BYTES) return { envelope: failClosed(tool, gateContext, "malformed"), sent: false };
  const fetchImpl = options.fetchImpl ?? globalThis.fetch;
  const endpoint = new URL(routeFor(tool), base);
  // sent is an attempted HTTP call. A fetch exception still counts, including a
  // timeout and a port where nothing is listening. It does not show that a
  // service received the request. A refusal earlier in this function leaves
  // sent false and never reaches here.
  // TEMPORARY (timeout, 429, 502, 503, 504) is tried again up to the cap.
  // ECONNREFUSED is NEEDS_HUMAN and is not tried again. The envelope's
  // failure_mode stays inside the pinned set either way.
  const outcome = await callWithClassifiedRetry(async () => {
    let response;
    try {
      response = await fetchImpl(endpoint, {
        method: "POST",
        headers: { "content-type": "application/json", accept: "application/json" },
        body: payload,
        redirect: "error",
        signal: AbortSignal.timeout(timeout),
      });
    } catch (error) {
      const timedOut = isTimeout(error);
      const failure = timedOut
        ? classifyFailure({ name: error?.name, timedOut: true, code: error?.code || error?.cause?.code, message: String(error?.message ?? error), collector: "verifier" })
        : classifyThrown(error);
      const err = new Error(timedOut ? "timeout" : "unreachable");
      err.failure = { ...failure, collector: "verifier" };
      err.kind = timedOut ? "timeout" : "unreachable";
      throw err;
    }
    const statusFailure = classifyFailure({ status: response.status, message: `HTTP ${response.status}`, collector: "verifier" });
    if (!response.ok && statusFailure.class === FAILURE_CLASS.TEMPORARY) {
      const err = new Error(`HTTP ${response.status}`);
      err.failure = statusFailure;
      err.status = response.status;
      err.response = response;
      throw err;
    }
    return { response, failure: response.ok ? null : statusFailure };
  // The proposal repair loop is the counted retry. This HTTP call fails closed
  // on the first timeout unless the caller sets retryCap. The class is still
  // TEMPORARY, so it is not treated as a refused connection.
  }, { retryCap: options.retryCap ?? 0, delay: options.delay ?? (async () => {}) });

  let response;
  let statusFailure = null;
  if (!outcome.ok) {
    if (outcome.error?.response) {
      response = outcome.error.response;
      statusFailure = outcome.failure;
    } else {
      const kind = outcome.error?.kind === "timeout" ? "timeout" : "unreachable";
      return { envelope: failClosed(tool, gateContext, kind), sent: true, request: body, failure: outcome.failure };
    }
  } else {
    response = outcome.value.response;
    statusFailure = outcome.value.failure;
  }
  let text = "";
  try {
    text = await response.text();
  } catch (error) {
    const timedOut = isTimeout(error);
    const failure = timedOut
      ? classifyFailure({ name: error?.name, timedOut: true, message: String(error?.message ?? error), collector: "verifier" })
      : classifyThrown(error);
    return { envelope: failClosed(tool, gateContext, timedOut ? "timeout" : "unreachable"), sent: true, request: body, failure: { ...failure, collector: "verifier" } };
  }
  if (Buffer.byteLength(text) > bodyLimit(tool) || MARKER.test(text)) {
    // On HTTP 200 this is the service breaking its envelope contract. Any other
    // status keeps the class of that status. The words are fixed: nothing from
    // the body is copied into the failure.
    const failure = response.status === 200
      ? envelopeFailure(tool, "the body was over the size limit or held a marker", response.status)
      : (statusFailure ?? classifyFailure({ status: response.status, message: `HTTP ${response.status}`, collector: "verifier" }));
    return { envelope: failClosed(tool, gateContext, "malformed"), sent: true, request: body, status: response.status, failure };
  }
  // The same duplicate-key decoder as MCP ingress. JSON.parse would keep the
  // last verdict, so a block followed by a pass would look like a pass.
  const decoded = decodeStrictJson(text);
  if (!decoded.ok || !plainObject(decoded.value)) {
    const failure = classifyFailure({
      contract: "unparseable-json",
      message: decoded.ok ? "not an object" : (decoded.error || "malformed JSON"),
      collector: "verifier",
      status: response.status,
      hint: "tests/verifier.test.mjs",
    });
    return { envelope: failClosed(tool, gateContext, "malformed"), sent: true, request: body, status: response.status, failure };
  }
  const parsed = decoded.value;
  // A pass is accepted only on HTTP 200. Any other status fails closed, even
  // when the body parses as a pass envelope.
  const service = serviceIdentity(parsed?.ontology);
  if (response.status !== 200) {
    return {
      envelope: failClosed(tool, gateContext, "malformed"),
      sent: true,
      request: body,
      status: response.status,
      service,
      failure: statusFailure ?? classifyFailure({ status: response.status, message: `HTTP ${response.status}`, collector: "verifier" }),
    };
  }
  // An HTTP 200 reply that settles as malformed or as an unknown schema or
  // version is schema drift, so it carries a contract failure and gets a
  // packet. The envelope's failure_mode is left as it is.
  const settled = settleReply(tool, gateContext, parsed, body);
  const mode = settled?.result?.failure_mode;
  const failure = ENVELOPE_CONTRACT_MODES.has(mode) ? envelopeFailure(tool, `failure mode ${mode}`, response.status) : null;
  return { envelope: settled, sent: true, request: body, status: response.status, service, failure };
}

const ENVELOPE_CONTRACT_MODES = new Set(["malformed-reply", "unknown-schema-or-version"]);

function envelopeFailure(tool, why, status) {
  return classifyFailure({
    contract: "verifier-envelope",
    message: `CONTRACT_VIOLATION verifier-envelope: the HTTP 200 reply for ${tool} failed closed, ${why}.`,
    collector: "verifier",
    status,
  });
}

export function canonicalJson(value) {
  return JSON.stringify(sortKeys(value));
}

function sortKeys(value) {
  if (Array.isArray(value)) return value.map(sortKeys);
  if (value && typeof value === "object") {
    const out = {};
    for (const key of Object.keys(value).sort()) out[key] = sortKeys(value[key]);
    return out;
  }
  return value;
}
