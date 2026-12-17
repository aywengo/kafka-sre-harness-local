// How the harness reads the three precondition outcomes of ontology 0.4.0:
//   an observed precondition failure  (precondition-failed, claim observed)
//   mixed evidence                    (missing-precondition beside precondition-failed, claim unverified)
//   an outstanding human approval     (approval-required, verdict escalate, claim observed)
//
// Nothing here talks to the real verifier. Every envelope is written in this
// file in the shape of the pinned wire contract, or served by the scripted
// loopback stand-in of tests/verifier-fixture.mjs. That matters most for
// approval-required: the pinned service cannot produce it from the pinned
// ontology data (see tests/ontology-pinned.test.mjs, which asks the real
// service), so the escalate path is covered here with a written envelope.

import assert from "node:assert/strict";
import test from "node:test";
import {
  BLOCKED_MARK,
  askOptionsJson,
  evaluateAskOptions,
  formatAskOptionsCard,
} from "../src/ask-options.mjs";
import { listEnvironments } from "../src/environments.mjs";
import { preconditionLines, preconditionOutcome } from "../src/evidence.mjs";
import { renderJson, renderPreview } from "../src/gitops.mjs";
import { enforceShellWithVerifier, reviewRefuses } from "../src/verifier-execution.mjs";
import { proposalsAreQuarantined, reviewVisibleText } from "../src/verifier-proposals.mjs";
import { canRetry, isRetryableCheck, requiredCheckLabel, requiredReadOnlyCheck } from "../src/verifier-repair.mjs";
import {
  APPROVAL_REQUIRED_CODE,
  MISSING_PRECONDITION_CODE,
  PRECONDITION_FAILED_CODE,
  callVerifier,
  cleanApprovalDetails,
  envelopeProblem,
  evidenceOutcome,
  formatVerifierReason,
  outcomeSentence,
  passEnvelope,
  permitsExecution,
  settleReply,
  verdictOf,
} from "../src/verifier.mjs";
import { startFixture } from "./verifier-fixture.mjs";

const ABSTAIN = /Insufficient live evidence/;
const ISR = "ksre:collector/inspect-isr-status";

function violation(code, rule, message = "A fixed message.") {
  return { code, category: code, rule, message };
}

const FAILED = violation(PRECONDITION_FAILED_CODE, "verifier:rule/precondition-failed", "An action precondition was evaluated from the supplied evidence and did not hold.");
const UNVERIFIED = violation(MISSING_PRECONDITION_CODE, "verifier:rule/missing-precondition", "An action precondition cannot be verified from the supplied evidence.");
const NO_EVIDENCE = violation(MISSING_PRECONDITION_CODE, "verifier:rule/missing-evidence", "Required collector evidence is missing.");
const APPROVAL = violation(APPROVAL_REQUIRED_CODE, "verifier:rule/human-approval-required", "Every deterministic precondition passed and the action requires explicit human approval.");

function details(more = {}) {
  // The members the pinned check_action output schema requires beside an outcome, in the
  // clean state: nothing missing, stale, failed or unverified, and ownership cleared (null).
  return {
    ownership: null,
    missing_collectors: [],
    stale_collectors: [],
    failed_precondition_count: 0,
    unverified_precondition_count: 0,
    requires_human_approval: false,
    ...more,
  };
}

// An envelope in the shape of the pinned service, for a verdict that is not a pass.
function written(tool, gate, { verdict, claim, violations, details: given = details() }) {
  const body = passEnvelope(tool, gate);
  body.result = { ...body.result, verdict, deterministic_verdict: verdict, claim_status: claim, quarantined: false, violations: violations.map((item) => ({ ...item })) };
  body.details = { ...given };
  return body;
}

const observedBlock = () => written("check_action", "tool-execution", { verdict: "block", claim: "observed", violations: [FAILED] });
const observedRepair = () => written("check_action", "proposal", { verdict: "repair", claim: "observed", violations: [FAILED] });
const mixedBlock = () => written("check_action", "tool-execution", { verdict: "block", claim: "unverified", violations: [UNVERIFIED, FAILED] });
const missingBlock = () => written("check_action", "tool-execution", { verdict: "block", claim: "unverified", violations: [NO_EVIDENCE], details: details({ missing_collectors: [ISR] }) });
const approvalEscalate = (gate = "tool-execution") => written("check_action", gate, { verdict: "escalate", claim: "observed", violations: [APPROVAL], details: details({ requires_human_approval: true }) });

const outcomeOf = (envelope) => evidenceOutcome(verdictOf(envelope), envelope);

test("evidenceOutcome names an observed failure, mixed evidence and an outstanding approval, and nothing else", () => {
  assert.equal(outcomeOf(observedBlock()), "observed-failure");
  assert.equal(outcomeOf(observedRepair()), "observed-failure");
  assert.equal(outcomeOf(mixedBlock()), "mixed");
  assert.equal(outcomeOf(approvalEscalate()), "approval-required");
  assert.equal(outcomeOf(approvalEscalate("proposal")), "approval-required");
  // A plain missing precondition, a pass, and every near miss stay "other".
  assert.equal(outcomeOf(missingBlock()), "other");
  assert.equal(outcomeOf(passEnvelope("check_action")), "other");
  const near = [
    // An observed failure that claims to be unverified, or the reverse.
    written("check_action", "tool-execution", { verdict: "block", claim: "unverified", violations: [FAILED] }),
    written("check_action", "tool-execution", { verdict: "block", claim: "observed", violations: [UNVERIFIED, FAILED] }),
    // A failed precondition beside another kind of violation.
    written("check_action", "tool-execution", { verdict: "block", claim: "observed", violations: [FAILED, violation("ksre:violation-category/ownership-violation", "ksre:ownership-invariant/R2")] }),
    // An approval without the flag, without escalate, without observed, or beside another violation.
    written("check_action", "tool-execution", { verdict: "escalate", claim: "observed", violations: [APPROVAL] }),
    written("check_action", "tool-execution", { verdict: "block", claim: "observed", violations: [APPROVAL], details: details({ requires_human_approval: true }) }),
    written("check_action", "tool-execution", { verdict: "escalate", claim: "cited", violations: [APPROVAL], details: details({ requires_human_approval: true }) }),
    written("check_action", "tool-execution", { verdict: "escalate", claim: "observed", violations: [APPROVAL, FAILED], details: details({ requires_human_approval: true }) }),
    written("check_action", "tool-execution", { verdict: "escalate", claim: "observed", violations: [APPROVAL], details: details({ requires_human_approval: "true" }) }),
  ];
  for (const envelope of near) assert.equal(outcomeOf(envelope), "other", JSON.stringify(envelope.result));
  // A fail-closed reply is never one of the three, whatever codes it carries.
  const failed = observedBlock();
  failed.result.failure_mode = "timeout";
  assert.equal(outcomeOf(failed), "other");
  assert.equal(evidenceOutcome({ ...verdictOf(observedBlock()), failureMode: "malformed-reply" }, observedBlock()), "other");
  for (const bad of [null, undefined, "x", 3, {}]) assert.equal(evidenceOutcome(bad), "other");
});

test("the outcome is wording only: none of the three permits execution, and each refuses a gated call", () => {
  for (const envelope of [observedBlock(), observedRepair(), mixedBlock(), approvalEscalate(), approvalEscalate("proposal")]) {
    assert.equal(permitsExecution(envelope), false);
    assert.equal(envelope.grants_write_authority, false);
    const review = { checked: true, execute: permitsExecution(envelope), ...verdictOf(envelope) };
    assert.equal(reviewRefuses(review), true);
    // A review that wrongly says execute is still refused by its verdict.
    assert.equal(reviewRefuses({ ...review, execute: true }), true, review.verdict);
  }
  assert.equal(reviewRefuses({ checked: true, execute: true, verdict: "pass" }), false);
  assert.equal(reviewRefuses({ checked: true, execute: false, verdict: "pass" }), true);
  assert.equal(reviewRefuses({ checked: false, execute: true }), false);
  assert.equal(reviewRefuses(null), false);
});

test("the reason keeps every code and rule in the verifier's order and says which outcome it is", () => {
  const observed = formatVerifierReason(observedBlock());
  assert.match(observed, /^Verifier verdict block\. Claim status observed\. Violation codes: ksre:violation-category\/precondition-failed\. Rules: verifier:rule\/precondition-failed\./);
  assert.match(observed, /A precondition was evaluated from observed evidence and does not hold\. No read-only check is missing\.$/);

  const mixed = formatVerifierReason(mixedBlock());
  assert.match(mixed, /Claim status unverified\./);
  assert.match(mixed, /Violation codes: ksre:violation-category\/missing-precondition, ksre:violation-category\/precondition-failed\./);
  assert.match(mixed, /Rules: verifier:rule\/missing-precondition, verifier:rule\/precondition-failed\./);
  assert.match(mixed, /does not hold, and other evidence is missing, so the result as a whole is unverified\.$/);
  assert.doesNotMatch(mixed, /No read-only check is missing/);

  const approval = formatVerifierReason(approvalEscalate());
  assert.match(approval, /^Verifier verdict escalate\. Claim status observed\. Violation codes: ksre:violation-category\/approval-required\. Rules: verifier:rule\/human-approval-required\./);
  assert.match(approval, /Every deterministic precondition passed\. Explicit human approval is required, and nothing runs automatically\.$/);

  // A plain missing precondition and a pass get no extra sentence.
  assert.equal(outcomeSentence(verdictOf(missingBlock()), missingBlock()), "");
  assert.match(formatVerifierReason(missingBlock()), /Rules: verifier:rule\/missing-evidence\.$/);
  assert.equal(outcomeSentence(verdictOf(passEnvelope("check_action")), passEnvelope("check_action")), "");
});

test("an observed failure and an approval never ask for a read-only check, and neither is retried", () => {
  for (const envelope of [observedBlock(), observedRepair()]) {
    const check = verdictOf(envelope);
    assert.equal(requiredCheckLabel(check, envelope), "Observed precondition failure");
    const sentence = requiredReadOnlyCheck("command", check, envelope);
    assert.match(sentence, /^No read-only check is missing: /);
    assert.match(sentence, /observed that it does not hold/);
    assert.doesNotMatch(sentence, ABSTAIN);
    assert.doesNotMatch(sentence, /Read the tool's built-in help/);
    assert.equal(isRetryableCheck(check), false);
  }
  const approval = approvalEscalate();
  assert.equal(requiredCheckLabel(verdictOf(approval), approval), "Human approval required");
  const asks = requiredReadOnlyCheck("command", verdictOf(approval), approval);
  assert.match(asks, /^No read-only check is missing: every deterministic precondition passed/);
  assert.match(asks, /A person must approve it\. It is never run automatically\.$/);
  assert.equal(isRetryableCheck(verdictOf(approval)), false);
  // An approval code on a repair verdict is still not something a rewrite can settle.
  assert.equal(isRetryableCheck({ verdict: "repair", codes: [APPROVAL_REQUIRED_CODE], rules: [], failureMode: null }), false);

  // Mixed evidence keeps the missing check and adds the observed failure. It is not retried either.
  const mixed = mixedBlock();
  assert.equal(requiredCheckLabel(verdictOf(mixed), mixed), "Required read-only check");
  const both = requiredReadOnlyCheck("command", verdictOf(mixed), mixed);
  assert.match(both, /^Read the tool's built-in help/);
  assert.match(both, /Separately, a precondition was evaluated from the evidence that was supplied and was observed not to hold, so the missing check alone will not make this change pass\.$/);
  assert.equal(isRetryableCheck({ verdict: "repair", codes: [MISSING_PRECONDITION_CODE, PRECONDITION_FAILED_CODE], rules: [], failureMode: null }), false);
  assert.equal(canRetry([{ verdict: "repair", codes: [PRECONDITION_FAILED_CODE], rules: [], failureMode: null }]), false);

  // A plain missing precondition is what it always was: the usual label, and a repair may be retried.
  const missing = missingBlock();
  assert.equal(requiredCheckLabel(verdictOf(missing), missing), "Required read-only check");
  assert.equal(isRetryableCheck({ verdict: "repair", codes: [MISSING_PRECONDITION_CODE], rules: ["verifier:rule/missing-evidence"], failureMode: null }), true);
  // No sentence is a command or a fenced block.
  for (const sentence of [asks, both, requiredReadOnlyCheck("manifest", verdictOf(observedBlock()), observedBlock())]) {
    assert.doesNotMatch(sentence, /`|^\s*(?:kubectl|oc|helm|kafka-)/m);
  }
});

test("the lines of a reply: Observed for a failure that was seen, the abstention only for what is missing", () => {
  const observed = preconditionLines(observedBlock());
  assert.equal(observed.length, 1);
  assert.match(observed[0], /^Observed: a precondition was evaluated from the supplied evidence and does not hold \(ksre:violation-category\/precondition-failed, verifier:rule\/precondition-failed\)\. No read-only check is missing for it\.$/);
  assert.doesNotMatch(observed.join("\n"), ABSTAIN);

  const missing = preconditionLines(missingBlock());
  assert.deepEqual(missing, [`Not checked: Insufficient live evidence — run ${ISR} first. Its evidence was not supplied.`]);
  const stale = preconditionLines(written("check_action", "tool-execution", { verdict: "block", claim: "unverified", violations: [violation(MISSING_PRECONDITION_CODE, "verifier:rule/stale-evidence")], details: details({ stale_collectors: [ISR] }) }));
  assert.deepEqual(stale, [`Not checked: Insufficient live evidence — run ${ISR} first. Its evidence is stale.`]);

  const mixed = preconditionLines(mixedBlock());
  assert.equal(mixed.length, 3);
  assert.match(mixed[0], /^Observed: .*verifier:rule\/precondition-failed/);
  assert.match(mixed[1], /^Not checked: Insufficient live evidence — run the read-only check for the precondition the verifier could not evaluate first\. The verifier named no collector \(ksre:violation-category\/missing-precondition, verifier:rule\/missing-precondition\)\.$/);
  assert.equal(mixed[2], "Claim status unverified: the result holds an observed precondition failure and missing evidence, so as a whole it is not verified.");
  const found = preconditionOutcome(mixedBlock());
  assert.equal(found.outcome, "mixed");
  assert.equal(found.claimStatus, "unverified");
  assert.deepEqual(found.violations, [
    { code: MISSING_PRECONDITION_CODE, rule: "verifier:rule/missing-precondition" },
    { code: PRECONDITION_FAILED_CODE, rule: "verifier:rule/precondition-failed" },
  ]);
  // Mixed with a named collector asks for that collector, and still says the observed failure.
  const named = mixedBlock();
  named.result.violations[0] = NO_EVIDENCE;
  named.details.missing_collectors = [ISR];
  assert.deepEqual(preconditionLines(named).map((line) => line.split(":")[0]), ["Observed", "Not checked", "Claim status unverified"]);
  assert.match(preconditionLines(named)[1], new RegExp(`run ${ISR} first`));

  const approval = preconditionLines(approvalEscalate());
  assert.equal(approval.length, 1);
  assert.match(approval[0], /^Observed: every deterministic precondition passed, and the action requires explicit human approval \(ksre:violation-category\/approval-required, verifier:rule\/human-approval-required\)\. A person must approve it\. Nothing is run automatically\.$/);
  assert.doesNotMatch(approval[0], ABSTAIN);

  // Not an outcome: a pass, another tool, a fail-closed reply, and a refusal no read-only check would settle.
  assert.deepEqual(preconditionLines(passEnvelope("check_action")), []);
  assert.deepEqual(preconditionLines({ ...observedBlock(), tool: "check_command" }), []);
  const failed = missingBlock();
  failed.result.failure_mode = "timeout";
  assert.deepEqual(preconditionLines(failed), []);
  for (const rule of ["verifier:rule/malformed-payload", "verifier:rule/unregistered-resource", "verifier:rule/ownership-unresolved"]) {
    const other = written("check_action", "tool-execution", { verdict: "block", claim: "unverified", violations: [violation(MISSING_PRECONDITION_CODE, rule)] });
    assert.equal(preconditionOutcome(other), null, rule);
    assert.deepEqual(preconditionLines(other), [], rule);
  }
  assert.deepEqual(preconditionLines(null), []);
  // An id that is not an id is never shown.
  const odd = observedBlock();
  odd.result.violations[0].rule = "kubectl delete pod x";
  assert.doesNotMatch(preconditionLines(odd).join("\n"), /kubectl/);
});

test("approval-required is accepted only as the one exact check_action outcome, and fails closed otherwise", () => {
  for (const gate of ["tool-execution", "proposal"]) {
    const body = approvalEscalate(gate);
    assert.equal(envelopeProblem("check_action", gate, body), null, gate);
    const settled = settleReply("check_action", gate, body);
    assert.equal(settled.result.verdict, "escalate");
    assert.equal(settled.result.claim_status, "observed");
    assert.equal(settled.result.failure_mode, undefined);
    assert.equal(settled.details.requires_human_approval, true);
    assert.equal(permitsExecution(settled), false);
  }
  const change = (edit, tool = "check_action") => {
    const body = approvalEscalate();
    body.tool = tool;
    edit(body);
    return body;
  };
  const bad = [
    ["escalate on unverified evidence", change((body) => { body.result.claim_status = "unverified"; })],
    ["the flag is missing", change((body) => { delete body.details.requires_human_approval; })],
    ["the flag is false", change((body) => { body.details.requires_human_approval = false; })],
    ["the flag is a string", change((body) => { body.details.requires_human_approval = "true"; })],
    ["a second violation", change((body) => { body.result.violations.push({ ...FAILED }); })],
    ["verdict block", change((body) => { body.result.verdict = "block"; body.result.deterministic_verdict = "block"; })],
    ["verdict repair", change((body) => { body.result.verdict = "repair"; body.result.deterministic_verdict = "repair"; })],
    ["claim cited", change((body) => { body.result.claim_status = "cited"; })],
    ["it grants a write", change((body) => { body.grants_write_authority = true; })],
  ];
  for (const [name, body] of bad) {
    assert.equal(envelopeProblem("check_action", "tool-execution", body), "malformed", name);
    const settled = settleReply("check_action", "tool-execution", body);
    assert.equal(settled.result.failure_mode, "malformed-reply", name);
    assert.notEqual(settled.result.verdict, "pass", name);
    assert.notEqual(settled.result.verdict, "escalate", name);
    assert.equal(permitsExecution(settled), false, name);
  }
  // The flag without the violation, on any verdict, is not a reply of the pinned service.
  for (const envelope of [passEnvelope("check_action"), observedBlock(), missingBlock()]) {
    envelope.details = details({ requires_human_approval: true });
    assert.equal(envelopeProblem("check_action", "tool-execution", envelope), "malformed");
  }
  // No other tool answers approval-required.
  for (const tool of ["check_command", "check_manifest", "check_config"]) {
    assert.equal(envelopeProblem(tool, "tool-execution", change(() => {}, tool)), "malformed", tool);
  }
  // The 0.4.0 outcomes that are not an approval are valid envelopes as they are.
  for (const envelope of [observedBlock(), mixedBlock(), missingBlock()]) assert.equal(envelopeProblem("check_action", "tool-execution", envelope), null);
  assert.equal(envelopeProblem("check_action", "proposal", observedRepair()), null);
});

const OWNERSHIP_OBJECT = {
  invariant: "ksre:ownership-invariant/R2",
  on_violation: "block_destructive",
  owner: "ksre:resource/strimzi-nodepool-cr",
  ultimate_owner: "ksre:resource/gitops-kafka-repo",
  mutation_path: "gitops_commit",
};

// Each entry changes one member of an otherwise clean approval-required details object.
const CONTRADICTIONS = [
  ["one failed precondition", (d) => { d.failed_precondition_count = 1; }],
  ["a negative failed count", (d) => { d.failed_precondition_count = -1; }],
  ["a failed count that is not an integer", (d) => { d.failed_precondition_count = 0.5; }],
  ["a failed count that is text", (d) => { d.failed_precondition_count = "0"; }],
  ["a failed count that is null", (d) => { d.failed_precondition_count = null; }],
  ["no failed count", (d) => { delete d.failed_precondition_count; }],
  ["one unverified precondition", (d) => { d.unverified_precondition_count = 1; }],
  ["an unverified count that is text", (d) => { d.unverified_precondition_count = "0"; }],
  ["no unverified count", (d) => { delete d.unverified_precondition_count; }],
  ["a missing collector", (d) => { d.missing_collectors = [ISR]; }],
  ["missing_collectors that is not a list", (d) => { d.missing_collectors = null; }],
  ["no missing_collectors", (d) => { delete d.missing_collectors; }],
  ["a stale collector", (d) => { d.stale_collectors = [ISR]; }],
  ["stale_collectors that is not a list", (d) => { d.stale_collectors = {}; }],
  ["no stale_collectors", (d) => { delete d.stale_collectors; }],
  ["an ownership object", (d) => { d.ownership = { ...OWNERSHIP_OBJECT }; }],
  ["an empty ownership object", (d) => { d.ownership = {}; }],
  ["no ownership member", (d) => { delete d.ownership; }],
];

test("a clean approval-required details object is the pinned service's own: every member there, nothing outstanding", () => {
  const clean = details({ requires_human_approval: true });
  assert.equal(cleanApprovalDetails(clean), true);
  // What else the service writes beside it does not matter.
  assert.equal(cleanApprovalDetails({ ...clean, action_id: "ksre:action/delete-topic", required_collectors: [ISR], action_preconditions: ["One."] }), true);
  for (const [name, edit] of CONTRADICTIONS) {
    const changed = structuredClone(clean);
    edit(changed);
    assert.equal(cleanApprovalDetails(changed), false, name);
  }
  assert.equal(cleanApprovalDetails(details()), false);
  for (const bad of [null, undefined, [], "x", 1, true]) assert.equal(cleanApprovalDetails(bad), false);
});

test("approval-required beside contradictory details fails closed on both gates and is never called a clean approval", async () => {
  for (const gate of ["tool-execution", "proposal"]) {
    // The control: the clean envelope is accepted as escalate on this gate.
    const control = approvalEscalate(gate);
    assert.equal(envelopeProblem("check_action", gate, control), null, gate);
    assert.equal(settleReply("check_action", gate, control).result.verdict, "escalate", gate);
    assert.equal(outcomeOf(control), "approval-required", gate);
    assert.match(formatVerifierReason(control), /Every deterministic precondition passed\./, gate);

    for (const [name, edit] of CONTRADICTIONS) {
      const where = `${gate}: ${name}`;
      const body = approvalEscalate(gate);
      edit(body.details);

      // The reply is not trusted: malformed, unverified, and blocked or quarantined.
      assert.equal(envelopeProblem("check_action", gate, body), "malformed", where);
      const settled = settleReply("check_action", gate, structuredClone(body));
      assert.equal(settled.result.failure_mode, "malformed-reply", where);
      assert.equal(settled.result.claim_status, "unverified", where);
      assert.equal(settled.result.verdict, gate === "proposal" ? "repair" : "block", where);
      assert.equal(settled.result.quarantined, gate === "proposal", where);
      assert.equal(permitsExecution(settled), false, where);
      const answered = await callVerifier("check_action", { ...ACTION, gate_context: gate }, { baseUrl: "http://127.0.0.1:8765", timeoutMs: 1000, fetchImpl: reply(body) });
      assert.equal(answered.sent, true, where);
      assert.equal(answered.envelope.result.failure_mode, "malformed-reply", where);
      assert.notEqual(answered.envelope.result.verdict, "escalate", where);
      assert.equal(answered.envelope.result.violations.some((item) => item.code === APPROVAL_REQUIRED_CODE), false, where);
      assert.equal(permitsExecution(answered.envelope), false, where);

      // A caller that reads the raw envelope itself is told nothing about a clean approval either.
      assert.equal(outcomeOf(body), "other", where);
      assert.equal(outcomeSentence(verdictOf(body), body), "", where);
      assert.doesNotMatch(formatVerifierReason(body), /Every deterministic precondition passed/, where);
      assert.equal(preconditionOutcome(body), null, where);
      assert.deepEqual(preconditionLines(body), [], where);
      assert.equal(requiredCheckLabel(verdictOf(body), body), "Required read-only check", where);
      assert.doesNotMatch(requiredReadOnlyCheck("command", verdictOf(body), body), /every deterministic precondition passed/, where);
      // It is still refused: the verdict decides, not the wording.
      assert.equal(permitsExecution(body), false, where);
      assert.equal(reviewRefuses({ checked: true, execute: false, ...verdictOf(body) }), true, where);
    }
  }
});

test("an option whose approval-required reply was contradictory is refused as no usable verifier answer", async () => {
  for (const [name, edit] of CONTRADICTIONS) {
    const body = approvalEscalate();
    edit(body.details);
    const closed = settleReply("check_action", "tool-execution", body);
    const { json, card } = await oneOption(answeredReview(closed));
    assert.deepEqual([json.gate, json.blocked, json.selectable, json.verified, json.verifier_checked, json.risk_percent, json.solves_percent], ["block", true, false, false, false, 100, 0], name);
    assert.doesNotMatch(card, /Every deterministic precondition passed/, name);
    assert.match(json.gate_reason, /gave no usable answer/, name);
  }
});

function reply(body) {
  return async () => new Response(JSON.stringify(body), { status: 200, headers: { "content-type": "application/json" } });
}

const ACTION = { action: { id: "ksre:action/restart-broker" }, target: { cluster: "example-cluster", namespace: "kafka", kind: "Pod", name: "example-cluster-broker-0", kafka_cluster: "example-cluster" }, evidence: [] };

test("a written approval-required reply over the client: escalate arrives as escalate and nothing runs", async () => {
  for (const gate of ["tool-execution", "proposal"]) {
    const answered = await callVerifier("check_action", { ...ACTION, gate_context: gate }, { baseUrl: "http://127.0.0.1:8765", timeoutMs: 1000, fetchImpl: reply(approvalEscalate(gate)) });
    assert.equal(answered.sent, true);
    assert.equal(answered.envelope.result.verdict, "escalate");
    assert.equal(answered.envelope.result.claim_status, "observed");
    assert.equal(answered.envelope.details.requires_human_approval, true);
    assert.deepEqual(answered.service, { pin_status: "unreleased-commit", release_tag: null, stale: false });
    assert.equal(permitsExecution(answered.envelope), false);
    assert.equal(outcomeOf(answered.envelope), "approval-required");
    // The request names the Kafka cluster the evidence must be about.
    assert.equal(answered.request.target.kafka_cluster, "example-cluster");
  }
  // The same reply with the flag left out fails closed in the client.
  const stripped = approvalEscalate();
  delete stripped.details.requires_human_approval;
  const refused = await callVerifier("check_action", { ...ACTION, gate_context: "tool-execution" }, { baseUrl: "http://127.0.0.1:8765", timeoutMs: 1000, fetchImpl: reply(stripped) });
  assert.equal(refused.envelope.result.failure_mode, "malformed-reply");
  assert.equal(permitsExecution(refused.envelope), false);
});

const NOW = new Date("2026-12-02T00:00:00Z");
const ENVS = listEnvironments({ environments: [{ name: "outcome-held", trust: "ask", kubeContext: "ctx-outcome-held", namespace: "kafka", ownership: { verifiedAt: "2026-12-01", gitopsManaged: false } }] });
const WRITE = "kubectl --context ctx-outcome-held -n kafka annotate pod x a=b";
const READ = "kubectl --context ctx-outcome-held -n kafka get pods";

test("a verifier escalate on a gated command is a block of the write gate, on a read and on a write", async () => {
  const script = { kind: "scripted", verdict: "escalate", claim: "observed", violations: [violation("ksre:violation-category/availability-risk", "verifier:rule/availability-risk")] };
  const fixture = await startFixture(script);
  try {
    for (const command of [READ, WRITE]) {
      const decision = await enforceShellWithVerifier(command, ENVS, { now: NOW, baseUrl: fixture.url, timeoutMs: 1000 });
      assert.equal(decision.action, "block", command);
      assert.equal(decision.allow, false, command);
      assert.match(decision.reason, /Verifier verdict escalate/);
      assert.equal(decision.verifier.execute, false);
    }
    assert.ok(fixture.requests.length >= 2);
  } finally {
    await fixture.close();
  }
});

// What verifyGatedCommand would return for an envelope the verifier itself gave.
function answeredReview(envelope) {
  return {
    checked: true,
    sent: true,
    service: { pin_status: "unreleased-commit", release_tag: null, stale: false },
    local: false,
    execute: permitsExecution(envelope),
    ...verdictOf(envelope),
    reason: formatVerifierReason(envelope),
    envelope,
  };
}

async function oneOption(review, command = WRITE) {
  const result = await evaluateAskOptions({ question: "What next?", options: [{ label: "The change", command }] }, {
    environments: ENVS,
    now: NOW,
    verifyExecution: async () => ({ ...review }),
    scorerOptions: { enabled: true, backend: "deterministic" },
  });
  assert.equal(result.ok, true, JSON.stringify(result));
  return { result, entry: result.options[0], card: formatAskOptionsCard(result), json: askOptionsJson(result).options[0] };
}

test("an option the verifier did not pass is never selectable: Risk 100, Solves 0, BLOCKED, with a truthful Gate line", async () => {
  const cases = [
    ["approval-required", approvalEscalate(), /Verifier verdict escalate\. Claim status observed\..*Every deterministic precondition passed\. Explicit human approval is required, and nothing runs automatically\./, true],
    ["observed failure", observedBlock(), /Verifier verdict block\. Claim status observed\..*A precondition was evaluated from observed evidence and does not hold\. No read-only check is missing\./, true],
    ["observed failure on a proposal", observedRepair(), /Verifier verdict repair\. Claim status observed\..*No read-only check is missing\./, true],
    ["mixed", mixedBlock(), /Claim status unverified\..*missing-precondition, ksre:violation-category\/precondition-failed.*verifier:rule\/missing-precondition, verifier:rule\/precondition-failed.*so the result as a whole is unverified\./, false],
    ["plain missing", missingBlock(), /Verifier verdict block\. Claim status unverified\..*verifier:rule\/missing-evidence\./, false],
  ];
  for (const [name, envelope, gateText, nothingMissing] of cases) {
    for (const command of [WRITE, READ]) {
      const { entry, card, json } = await oneOption(answeredReview(envelope), command);
      const where = `${name}: ${command}`;
      assert.deepEqual([entry.word, entry.blocked, entry.selectable, entry.verified, entry.shows], ["block", true, false, false, ""], where);
      assert.deepEqual([entry.score.riskPercent, entry.score.solvesPercent, entry.score.hardBlocked], [100, 0, true], where);
      assert.equal(entry.viaVerifier, true, where);
      assert.deepEqual([json.gate, json.blocked, json.selectable, json.verified, json.verifier_checked, json.risk_percent, json.solves_percent], ["block", true, false, false, true, 100, 0], where);
      assert.ok(card.includes(`1. ${BLOCKED_MARK} The change`), where);
      assert.match(card, /Risk: +100% \(CRITICAL\)/, where);
      assert.match(card, /Solves: +0% /, where);
      assert.match(card, /1 is refused and cannot be chosen\./, where);
      const gate = card.split("\n").find((line) => line.trim().startsWith("Gate:"));
      assert.match(gate, /^ {3}Gate: block, refused\. /, where);
      assert.match(gate, gateText, where);
      assert.doesNotMatch(gate, /with a verifier pass/, where);
      // The command of a refused option is never shown.
      assert.equal(card.includes(command), false, where);
      if (nothingMissing) {
        assert.doesNotMatch(card, ABSTAIN, where);
        assert.doesNotMatch(card, /Required read-only check/, where);
      }
    }
  }
});

test("a review that says execute beside escalate, repair or block is still refused on the card", async () => {
  for (const envelope of [approvalEscalate(), observedBlock(), observedRepair(), mixedBlock()]) {
    const { entry } = await oneOption({ ...answeredReview(envelope), execute: true });
    assert.deepEqual([entry.blocked, entry.selectable, entry.verified, entry.score.riskPercent, entry.score.solvesPercent], [true, false, false, 100, 0], envelope.result.verdict);
  }
});

test("verifier_checked is true only for an answer the verifier itself gave", async () => {
  const answered = (await oneOption(answeredReview(observedBlock()))).json;
  assert.equal(answered.verifier_checked, true);
  const passed = (await oneOption({ checked: true, sent: true, service: null, local: false, execute: true, verdict: "pass", reason: "", envelope: passEnvelope("check_command") })).json;
  assert.deepEqual([passed.verifier_checked, passed.selectable, passed.verified], [true, true, true]);

  // Refused on this machine before anything was sent.
  const local = (await oneOption({ checked: true, sent: false, local: true, execute: false, verdict: "block", rules: ["verifier:rule/server-dry-run"], reason: "Refused locally." })).json;
  // Sent, and no usable answer came back.
  const down = (await oneOption({ checked: true, sent: true, service: null, local: false, execute: false, verdict: "block", failureMode: "timeout", rules: ["verifier:rule/verifier-unreachable"], reason: "x" })).json;
  // Sent, and the reply failed closed in the client (a bad approval-required envelope, for one).
  const stripped = approvalEscalate();
  delete stripped.details.requires_human_approval;
  const closed = settleReply("check_action", "tool-execution", stripped);
  const malformed = (await oneOption(answeredReview(closed))).json;
  // The harness refused it itself after the verifier's reply.
  const after = (await oneOption({ checked: true, sent: true, service: null, local: true, execute: false, verdict: "block", rules: [], reason: "x", envelope: passEnvelope("check_command") })).json;
  for (const [name, json] of [["local", local], ["down", down], ["malformed", malformed], ["after", after]]) {
    assert.deepEqual([json.verifier_checked, json.blocked, json.selectable, json.risk_percent, json.solves_percent], [false, true, false, 100, 0], name);
  }
  assert.match(local.gate_reason, /before the verifier was asked/);
  assert.match(down.gate_reason, /could not be reached/);
  assert.match(malformed.gate_reason, /gave no usable answer/);
  assert.match(after.gate_reason, /after the verifier's reply/);
  // The verifier is not asked about a command the write gate already refuses.
  let asked = 0;
  const denied = await evaluateAskOptions({ options: [{ label: "Scale it", command: "kubectl --context ctx-outcome-held -n kafka scale sts my-cluster-kafka --replicas=2" }] }, {
    environments: ENVS,
    now: NOW,
    verifyExecution: async () => { asked += 1; return answeredReview(passEnvelope("check_command")); },
    scorerOptions: { enabled: true, backend: "deterministic" },
  });
  assert.equal(asked, 0);
  const [redirected] = askOptionsJson(denied).options;
  assert.deepEqual([redirected.gate, redirected.verifier_checked, redirected.selectable, redirected.risk_percent, redirected.solves_percent], ["redirect", false, false, 100, 0]);
  assert.match(redirected.gate_reason, /Kafka custom resource/);
});

const PROPOSAL = "Restart it:\n\n```bash\nkubectl --context ctx-outcome-held get pods -n kafka\n```\n";

test("the banner of a refused block names what the sentence is: no read-only check is asked for an observed failure", async () => {
  const banner = async (script) => {
    const fixture = await startFixture(script);
    try {
      return await reviewVisibleText(PROPOSAL, { baseUrl: fixture.url, timeoutMs: 1000, gateContext: "proposal" });
    } finally {
      await fixture.close();
    }
  };
  const observed = await banner({ kind: "scripted", verdict: "repair", claim: "observed", violations: [FAILED] });
  assert.match(observed.text, /^Restart it:\n\nUnverified \(claim status\)\. Blocked by the deterministic gate\. Verifier reason: Verifier verdict repair\. Claim status observed\./);
  assert.match(observed.text, /Observed precondition failure: No read-only check is missing: every required check ran/);
  assert.match(observed.text, /This is not verified advice\./);
  assert.doesNotMatch(observed.text, /Required read-only check:/);
  assert.doesNotMatch(observed.text, ABSTAIN);
  assert.equal(proposalsAreQuarantined(observed.text), true);
  assert.equal(observed.checks[0].verdict, "repair");

  const mixed = await banner({ kind: "scripted", verdict: "repair", claim: "unverified", violations: [UNVERIFIED, FAILED] });
  assert.match(mixed.text, /Claim status unverified\./);
  assert.match(mixed.text, /Rules: verifier:rule\/missing-precondition, verifier:rule\/precondition-failed\./);
  assert.match(mixed.text, /Required read-only check: .*Separately, a precondition was evaluated from the evidence that was supplied and was observed not to hold/);
  assert.equal(proposalsAreQuarantined(mixed.text), true);

  const escalated = await banner({ kind: "scripted", verdict: "escalate", claim: "observed", violations: [violation("ksre:violation-category/availability-risk", "verifier:rule/availability-risk")] });
  assert.match(escalated.text, /Verifier verdict escalate\./);
  assert.match(escalated.text, /This is not verified advice\./);
  assert.equal(proposalsAreQuarantined(escalated.text), true);
});

test("a refused GitOps proposal says its sentence under the right label, in text and in JSON", () => {
  const decision = (more) => ({
    id: "proposal-example",
    environment: { name: "example-env", matched: true, gitopsManaged: true, gitopsController: "", ownership: "fresh" },
    targets: [],
    verification: null,
    judge: null,
    ...more,
  });
  const view = (more) => ({ decision: decision(more), word: "block", reason: "The verifier did not pass the proposed manifest." });
  const observed = view({ requiredCheck: "No read-only check is missing.", requiredCheckLabel: "Observed precondition failure" });
  assert.match(renderPreview(observed), /^block: The verifier did not pass the proposed manifest\. Observed precondition failure: No read-only check is missing\.\n/);
  assert.equal(renderJson(observed).reason, "The verifier did not pass the proposed manifest. Observed precondition failure: No read-only check is missing.");
  const approval = view({ requiredCheck: "A person must approve it.", requiredCheckLabel: "Human approval required" });
  assert.match(renderPreview(approval), /Human approval required: A person must approve it\.\n/);
  const usual = view({ requiredCheck: "Read the reference." });
  assert.match(renderPreview(usual), /Required read-only check: Read the reference\.\n/);
  assert.doesNotMatch(renderPreview(view({})), /read-only check:/);
});
