import assert from "node:assert/strict";
import test from "node:test";
import { ONTOLOGY_PIN } from "../src/ontology-pin.mjs";
import {
  DEFAULT_JUDGE_TIMEOUT_MS,
  MAX_BODY_BYTES,
  VERIFIER_TOOLS,
  callVerifier,
  passEnvelope,
  permitsExecution,
  resolveJudgeTimeout,
  routeFor,
} from "../src/verifier.mjs";
import { RISK_CHECKLIST, riskEnvelope, startFixture } from "./verifier-fixture.mjs";

const GATES = ["proposal", "tool-execution"];
const SUMMARY = "Restart broker 0 after the in-sync replicas recover.";
const REJECTED = "The manifest names a field the check rejects.";

function given(gate, extra = {}) {
  return {
    bundle_digest: ONTOLOGY_PIN.bundle_digest,
    claim_status: "cited",
    contract_version: ONTOLOGY_PIN.version,
    deterministic_verdict: "pass",
    gate_context: gate,
    quarantined: false,
    verdict: "pass",
    violations: [],
    ...extra,
  };
}

function risk(gate = "proposal", overrides = {}) {
  return {
    gate_context: gate,
    deterministic_result: given(gate),
    proposal: { kind: "mutation", summary: SUMMARY },
    ...overrides,
  };
}

// A fetch that answers every call with one body and keeps what it was sent.
function replying(body, status = 200) {
  const calls = [];
  const fetchImpl = async (url, init) => {
    calls.push({ url: String(url), body: JSON.parse(init.body) });
    return { status, text: async () => (typeof body === "string" ? body : JSON.stringify(body)) };
  };
  return { calls, fetchImpl };
}

function ask(args, body, options = {}, status = 200) {
  const fake = replying(body, status);
  return callVerifier("evaluate_risk", args, { baseUrl: "http://127.0.0.1:8765", timeoutMs: 1000, fetchImpl: fake.fetchImpl, ...options })
    .then((reply) => ({ ...reply, calls: fake.calls }));
}

const rulesOf = (envelope) => envelope.result.violations.map((item) => item.rule);

const ESCALATE_DETAILS = {
  enabled: true,
  status: "escalate",
  called: true,
  impact: "high-impact",
  verdict: "escalate",
  requires_human_confirmation: true,
  advisory: { rationale: "Broker 0 holds the only caught-up replica of one partition.", checklist: RISK_CHECKLIST.map((item) => ({ ...item })) },
};

const WARN_DETAILS = {
  enabled: true,
  status: "warn",
  called: true,
  impact: "high-impact",
  verdict: "warn",
  advisory: { rationale: null, checklist: RISK_CHECKLIST.map((item) => ({ ...item })) },
};

const PASS_DETAILS = { enabled: true, status: "pass", called: true, impact: "high-impact", verdict: "pass" };

function annotated(gate = "proposal") {
  return riskEnvelope({ gate, verdict: "pass", claim: "cited", judge: { action: "annotate", note: "advisory" }, judgeDetails: WARN_DETAILS });
}

function escalated(gate = "proposal") {
  return riskEnvelope({
    gate,
    verdict: "escalate",
    deterministic: "pass",
    violations: [],
    claim: "cited",
    judge: { action: "escalate", note: "judge-escalation" },
    judgeDetails: ESCALATE_DETAILS,
  });
}

test("evaluate_risk is the eighth tool and is routed to its own path", () => {
  assert.equal(VERIFIER_TOOLS.length, 8);
  assert.equal(VERIFIER_TOOLS.at(-1), "evaluate_risk");
  assert.equal(routeFor("evaluate_risk"), "/v1/evaluate-risk");
});

test("a judge annotation, a raised escalate, and a judge-not-enabled repair are accepted as they came", async () => {
  for (const gate of GATES) {
    const cases = [
      ["annotate", annotated(gate)],
      ["escalate", escalated(gate)],
      ["not enabled", riskEnvelope({ gate, verdict: gate === "proposal" ? "repair" : "block" })],
      ["a pass with no claim_status and no quarantined", riskEnvelope({ gate, verdict: "pass", claim: null, quarantined: null, judgeDetails: PASS_DETAILS })],
    ];
    for (const [label, body] of cases) {
      const reply = await ask(risk(gate), body);
      assert.equal(reply.sent, true, `${gate} ${label}`);
      assert.equal(reply.status, 200, `${gate} ${label}`);
      assert.deepEqual(reply.envelope, body, `${gate} ${label}`);
      assert.equal(reply.calls.length, 1);
      assert.equal(new URL(reply.calls[0].url).pathname, "/v1/evaluate-risk");
      const sent = reply.calls[0].body;
      assert.equal(sent.gate_context, gate);
      assert.equal(sent.api_version, "1");
      assert.equal(sent.expected_ontology_version, ONTOLOGY_PIN.version);
      assert.equal(sent.expected_bundle_digest, ONTOLOGY_PIN.bundle_digest);
      assert.deepEqual(sent.proposal, { kind: "mutation", summary: SUMMARY });
      assert.deepEqual(sent.deterministic_result, given(gate));
    }
  }
});

test("the escalate reply says a person must confirm, and no evaluate_risk reply permits execution", async () => {
  const reply = await ask(risk("tool-execution"), escalated("tool-execution"));
  assert.equal(reply.envelope.result.verdict, "escalate");
  assert.equal(reply.envelope.result.deterministic_verdict, "pass");
  assert.equal(reply.envelope.details.judge.requires_human_confirmation, true);
  assert.equal(permitsExecution(reply.envelope), false);
  const pass = riskEnvelope({ gate: "tool-execution", verdict: "pass", claim: "observed", judgeDetails: PASS_DETAILS });
  assert.equal(permitsExecution(pass), false);
  // The same envelope under another tool name is a permit, so the guard is the tool name.
  assert.equal(permitsExecution({ ...pass, tool: "check_command" }), true);
});

function copy(body, change) {
  const clone = structuredClone(body);
  change(clone);
  return clone;
}

test("a reply that is not exactly what the contract allows fails closed", async () => {
  const rules = {
    shape: "verifier:rule/evaluation-error",
    digest: "verifier:rule/bundle-digest-mismatch",
    version: "verifier:rule/ontology-version-mismatch",
  };
  const forGate = (gate) => {
  const repair = riskEnvelope({ gate, verdict: gate === "proposal" ? "repair" : "block" });
  return [
    ["a details.judge member is missing", escalated(gate), (b) => { delete b.details.judge.fail_safe; }, rules.shape],
    ["a details.judge member is unknown", escalated(gate), (b) => { b.details.judge.model = "demo-model"; }, rules.shape],
    ["details has no judge", repair, (b) => { b.details = {}; }, rules.shape],
    ["details has another member", repair, (b) => { b.details.findings = []; }, rules.shape],
    ["the judge status is unknown", repair, (b) => { b.details.judge.status = "approved"; }, rules.shape],
    ["the judge impact is unknown", escalated(gate), (b) => { b.details.judge.impact = "medium"; }, rules.shape],
    ["the judge verdict is a verdict word", escalated(gate), (b) => { b.details.judge.verdict = "block"; }, rules.shape],
    ["the judge failure is unknown", repair, (b) => { b.details.judge.failure = "slow"; }, rules.shape],
    ["enabled is a string", repair, (b) => { b.details.judge.enabled = "false"; }, rules.shape],
    ["enabled is true for a judge that is not enabled", repair, (b) => { b.details.judge.enabled = true; }, rules.shape],
    ["called is true for a judge that was not asked", repair, (b) => { b.details.judge.called = true; }, rules.shape],
    ["a person is not asked to confirm an escalate", escalated(gate), (b) => { b.details.judge.requires_human_confirmation = false; }, rules.shape],
    ["a person is asked to confirm a repair", repair, (b) => { b.details.judge.requires_human_confirmation = true; }, rules.shape],
    ["the advisory is not an object", annotated(gate), (b) => { b.details.judge.advisory = "careful"; }, rules.shape],
    ["the advisory has four checklist items", annotated(gate), (b) => { b.details.judge.advisory.checklist.pop(); }, rules.shape],
    ["the checklist repeats an id", annotated(gate), (b) => { b.details.judge.advisory.checklist[1].id = "missing-caveats"; }, rules.shape],
    ["the checklist has an unknown status", annotated(gate), (b) => { b.details.judge.advisory.checklist[0].status = "fine"; }, rules.shape],
    ["the advisory has a member of its own", annotated(gate), (b) => { b.details.judge.advisory.model = "demo"; }, rules.shape],
    ["the rationale is not printable ASCII", annotated(gate), (b) => { b.details.judge.advisory.rationale = "café"; }, rules.shape],
    ["the rationale is over 600 characters", annotated(gate), (b) => { b.details.judge.advisory.rationale = "a".repeat(601); }, rules.shape],
    ["the verdict is unverified", repair, (b) => { b.result.verdict = "unverified"; b.result.deterministic_verdict = "unverified"; }, rules.shape],
    ["the deterministic verdict is unverified", repair, (b) => { b.result.deterministic_verdict = "unverified"; }, rules.shape],
    ["the claim status is unknown", repair, (b) => { b.result.claim_status = "guess"; }, rules.shape],
    ["quarantined is a string", repair, (b) => { b.result.quarantined = "no"; }, rules.shape],
    ["a pass is raised to escalate with no judge", repair, (b) => { b.result.deterministic_verdict = "pass"; b.result.verdict = "escalate"; b.result.claim_status = "cited"; b.result.violations = []; b.details.judge.requires_human_confirmation = true; }, rules.shape],
    ["the verdict differs from the deterministic one with no judge", repair, (b) => { b.result.deterministic_verdict = b.result.verdict === "block" ? "repair" : "block"; }, rules.shape],
    ["the judge escalates a deterministic repair", escalated(gate), (b) => { b.result.deterministic_verdict = "repair"; }, rules.shape],
    ["an annotation changes the verdict", annotated(gate), (b) => { b.result.verdict = "repair"; b.result.deterministic_verdict = "pass"; }, rules.shape],
    ["the judge action is block", annotated(gate), (b) => { b.result.judge.action = "block"; }, rules.shape],
    ["the judge action is missing", annotated(gate), (b) => { delete b.result.judge.action; }, rules.shape],
    ["the judge note is missing", annotated(gate), (b) => { delete b.result.judge.note; }, rules.shape],
    ["the judge note is free text", annotated(gate), (b) => { b.result.judge.note = "Run kubectl delete pod now"; }, rules.shape],
    ["the judge member has another member", annotated(gate), (b) => { b.result.judge.model = "demo"; }, rules.shape],
    ["the judge member is a string", annotated(gate), (b) => { b.result.judge = "annotate"; }, rules.shape],
    ["a pass keeps a violation", annotated(gate), (b) => { b.result.violations = riskEnvelope().result.violations; }, rules.shape],
    ["a pass is unverified", annotated(gate), (b) => { b.result.claim_status = "unverified"; }, rules.shape],
    ["an escalate is unverified", escalated(gate), (b) => { b.result.claim_status = "unverified"; }, rules.shape],
    ["a violation has no rule", repair, (b) => { delete b.result.violations[0].rule; }, rules.shape],
    ["a failure mode is unknown", repair, (b) => { b.result.failure_mode = "slow"; }, rules.shape],
    ["the gate differs from the request", repair, (b) => { b.result.gate_context = gate === "proposal" ? "tool-execution" : "proposal"; }, rules.shape],
    ["the gate is missing", repair, (b) => { delete b.result.gate_context; }, rules.shape],
    ["the tool is another tool", repair, (b) => { b.tool = "check_command"; }, rules.shape],
    ["the tool is unknown", repair, (b) => { b.tool = "unknown"; }, rules.shape],
    ["the envelope has another member", repair, (b) => { b.extra = true; }, rules.shape],
    ["the write authority is granted", repair, (b) => { b.grants_write_authority = true; }, rules.shape],
    ["the write authority is missing", repair, (b) => { delete b.grants_write_authority; }, rules.shape],
    ["the api version is 2", repair, (b) => { b.api_version = "2"; }, rules.shape],
    ["the result bundle digest is wrong", repair, (b) => { b.result.bundle_digest = `sha256:${"0".repeat(64)}`; }, rules.digest],
    ["the ontology bundle digest is wrong", repair, (b) => { b.ontology.bundle_digest = `sha256:${"0".repeat(64)}`; }, rules.digest],
    ["the contract version is the old line", repair, (b) => { b.result.contract_version = "0.2.0"; }, rules.version],
    ["the ontology commit is another commit", repair, (b) => { b.ontology.git_commit = "0".repeat(40); }, rules.version],
    ["a release pin has an empty release tag", repair, (b) => { b.ontology.pin_status = "release"; b.ontology.release_tag = ""; }, rules.version],
    ["a release pin has no release tag", repair, (b) => { b.ontology.pin_status = "release"; b.ontology.release_tag = null; }, rules.version],
    ["the pin status is unknown", repair, (b) => { b.ontology.pin_status = "candidate"; }, rules.version],
    ["an unreleased commit names a release tag", repair, (b) => { b.ontology.pin_status = "unreleased-commit"; b.ontology.release_tag = "v0.4.0"; }, rules.version],
    ["an unreleased commit has no release_tag member", repair, (b) => { b.ontology.pin_status = "unreleased-commit"; delete b.ontology.release_tag; }, rules.version],
    ["a release pin names a tag of the old line", repair, (b) => { b.ontology.pin_status = "release"; b.ontology.release_tag = "v0.3.0"; }, rules.version],
    ["the ontology version is the old line", repair, (b) => { b.ontology.version = "0.3.0"; }, rules.version],
    ["the contract version is the 0.3 line", repair, (b) => { b.result.contract_version = "0.3.0"; }, rules.version],
  ];
  };
  for (const gate of GATES) {
    for (const [label, base, change, rule] of forGate(gate)) {
      const body = copy(base, change);
      const wanted = gate === "proposal" ? "repair" : "block";
      const reply = await ask(risk(gate), body);
      assert.equal(reply.sent, true, label);
      assert.equal(reply.envelope.tool, "evaluate_risk", label);
      assert.equal(reply.envelope.result.verdict, wanted, `${gate}: ${label}`);
      assert.equal(reply.envelope.result.claim_status, "unverified", `${gate}: ${label}`);
      assert.deepEqual(rulesOf(reply.envelope), [rule], `${gate}: ${label}`);
      assert.deepEqual(reply.envelope.details, {}, `${gate}: ${label}: the client invents no judge block`);
      assert.equal(reply.envelope.grants_write_authority, false);
    }
  }
});

// The pin is an unreleased commit of 0.4.0. The same commit and digest served as a release is the
// other identity, so it is a stale service: the inverse of the 0.3.0 pin, which was the release.
test("a release identity with the pinned commit and digest is a stale service and is not accepted", async () => {
  for (const gate of GATES) {
    const body = copy(riskEnvelope({ gate, verdict: gate === "proposal" ? "repair" : "block" }), (b) => {
      b.ontology.pin_status = "release";
      b.ontology.release_tag = "v0.4.0";
    });
    const reply = await ask(risk(gate), body);
    const wanted = gate === "proposal" ? "repair" : "block";
    assert.equal(reply.sent, true, gate);
    assert.equal(reply.service.pin_status, "release", gate);
    assert.equal(reply.service.release_tag, "v0.4.0", gate);
    assert.equal(reply.service.stale, true, gate);
    assert.equal(reply.envelope.result.verdict, wanted, gate);
    assert.deepEqual(rulesOf(reply.envelope), ["verifier:rule/stale-service"], gate);
    assert.equal(reply.envelope.ontology.pin_status, "unreleased-commit", gate);
    assert.equal(reply.envelope.ontology.release_tag, null, gate);
  }
});

test("the configured unreleased-commit identity is accepted, and any release tag is a stale service", async () => {
  const pass = riskEnvelope({ gate: "tool-execution", verdict: "pass", claim: "observed", judgeDetails: PASS_DETAILS });
  const accepted = await ask(risk("tool-execution"), pass);
  assert.equal(accepted.service.pin_status, "unreleased-commit");
  assert.equal(accepted.service.release_tag, null);
  assert.equal(accepted.service.stale, false);
  assert.equal(accepted.envelope.result.verdict, "pass");
  for (const tag of ["v0.4.0", "v0.4.1"]) {
    const body = copy(pass, (b) => { b.ontology.pin_status = "release"; b.ontology.release_tag = tag; });
    const reply = await ask(risk("tool-execution"), body);
    assert.equal(reply.service.release_tag, tag);
    assert.equal(reply.service.stale, true, tag);
    assert.equal(reply.envelope.result.verdict, "block", tag);
    assert.deepEqual(rulesOf(reply.envelope), ["verifier:rule/stale-service"], tag);
  }
});

test("a reply weaker than the verdict it was given is not trusted, and a stronger one is", async () => {
  const strong = {
    block: riskEnvelope({ verdict: "block" }),
    repair: riskEnvelope({ verdict: "repair" }),
    escalate: escalated(),
    pass: riskEnvelope({ verdict: "pass", claim: "cited", judgeDetails: PASS_DETAILS }),
  };
  const order = ["pass", "escalate", "repair", "block"];
  for (const asked of order) {
    for (const answered of order) {
      const args = risk("proposal", { deterministic_result: given("proposal", { verdict: asked, deterministic_verdict: asked, violations: [] }) });
      const reply = await ask(args, strong[answered]);
      const lowered = order.indexOf(answered) < order.indexOf(asked);
      const rules = rulesOf(reply.envelope);
      if (lowered) {
        assert.ok(rules.includes("verifier:rule/evaluation-error"), `${asked} then ${answered} is not trusted`);
        // A pass that is weaker than a repair or an escalate is shown as the proposal repair, a block stays a block.
        assert.equal(reply.envelope.result.verdict, asked === "block" ? "block" : "repair", `${asked} then ${answered}`);
      } else {
        assert.equal(reply.envelope.result.verdict, answered, `${asked} then ${answered}`);
        assert.deepEqual(reply.envelope, strong[answered], `${asked} then ${answered}`);
      }
    }
  }
});

test("a deterministic_verdict of block is held to as well, and another word gives no floor", async () => {
  const split = risk("proposal", { deterministic_result: given("proposal", { verdict: "repair", deterministic_verdict: "block" }) });
  const lowered = await ask(split, riskEnvelope({ verdict: "repair" }));
  assert.equal(lowered.envelope.result.verdict, "block");
  assert.equal(lowered.envelope.result.deterministic_verdict, "block");
  for (const word of ["BLOCK", "Block", " block", ["block"], 3, null]) {
    const args = risk("proposal", { deterministic_result: given("proposal", { verdict: word, deterministic_verdict: word }) });
    const reply = await ask(args, "not json");
    assert.equal(reply.envelope.result.verdict, "repair", JSON.stringify(word));
  }
});

class Timeout extends Error {
  constructor() {
    super("timed out");
    this.name = "TimeoutError";
  }
}

test("every envelope this client builds for evaluate_risk is block when the request said block", async () => {
  for (const gate of GATES) {
    const args = (extra = {}) => risk(gate, { deterministic_result: given(gate, { verdict: "block", deterministic_verdict: "block", violations: [] }), ...extra });
    const valid = riskEnvelope({ gate, verdict: "repair" });
    const paths = {
      unreachable: () => callVerifier("evaluate_risk", args(), { baseUrl: "http://127.0.0.1:8765", timeoutMs: 1000, fetchImpl: async () => { throw new Error("refused"); } }),
      timeout: () => callVerifier("evaluate_risk", args(), { baseUrl: "http://127.0.0.1:8765", timeoutMs: 1000, fetchImpl: async () => { throw new Timeout(); } }),
      "malformed body": () => ask(args(), "not json"),
      "not an envelope": () => ask(args(), { nope: true }),
      "bad status": () => ask(args(), valid, {}, 500),
      oversize: () => ask(args(), "x".repeat(MAX_BODY_BYTES + 1)),
      "a weaker reply": () => ask(args(), valid),
      "a bad timeout setting": () => ask(args(), valid, { timeoutMs: 10 }),
      "a bad url": () => ask(args(), valid, { baseUrl: "http://example.com:8765" }),
      "a request too large to send": () => ask(args({ padding: "p".repeat(MAX_BODY_BYTES) }), valid),
      credential: () => ask(args({ proposal: { kind: "mutation", summary: "Set password=EXAMPLE on the demo broker." } }), valid),
      "a reply that repeats the proposal": () => ask(args(), riskEnvelope({ verdict: "block", violations: [{ code: "ksre:violation-category/missing-precondition", category: "ksre:violation-category/missing-precondition", rule: "verifier:rule/judge-not-enabled", message: SUMMARY }] })),
    };
    for (const [label, run] of Object.entries(paths)) {
      const reply = await run();
      assert.equal(reply.envelope.tool, "evaluate_risk", `${gate} ${label}`);
      assert.equal(reply.envelope.result.verdict, "block", `${gate} ${label}`);
      assert.equal(reply.envelope.result.deterministic_verdict, "block", `${gate} ${label}`);
      assert.equal(reply.envelope.grants_write_authority, false);
    }
  }
  // Without the block in the request the proposal gate keeps its repair.
  const plain = await callVerifier("evaluate_risk", risk("proposal"), { baseUrl: "http://127.0.0.1:8765", timeoutMs: 1000, fetchImpl: async () => { throw new Error("refused"); } });
  assert.equal(plain.envelope.result.verdict, "repair");
  assert.equal(plain.envelope.result.deterministic_verdict, "repair");
});

test("a call with no gate_context, or one that is not exactly a gate word, is not sent", async () => {
  for (const value of [undefined, null, "", "Proposal", "proposal ", "execution", 5, ["proposal"], { gate: "proposal" }]) {
    const args = risk("proposal");
    if (value === undefined) delete args.gate_context;
    else args.gate_context = value;
    const fake = replying(riskEnvelope());
    const reply = await callVerifier("evaluate_risk", args, { baseUrl: "http://127.0.0.1:8765", timeoutMs: 1000, fetchImpl: fake.fetchImpl });
    assert.equal(reply.sent, false, JSON.stringify(value));
    assert.equal(fake.calls.length, 0, JSON.stringify(value));
    assert.equal(reply.envelope.tool, "evaluate_risk");
    assert.equal(reply.envelope.result.verdict, "block", JSON.stringify(value));
    assert.equal(reply.envelope.result.gate_context, "tool-execution");
  }
  for (const args of [undefined, null, "proposal", 7]) {
    const fake = replying(riskEnvelope());
    const reply = await callVerifier("evaluate_risk", args, { baseUrl: "http://127.0.0.1:8765", timeoutMs: 1000, fetchImpl: fake.fetchImpl });
    assert.equal(reply.sent, false);
    assert.equal(fake.calls.length, 0);
    assert.equal(reply.envelope.result.verdict, "block");
  }
});

test("a credential in the request is not sent, and the reply is block", async () => {
  const fake = replying(riskEnvelope());
  const reply = await callVerifier("evaluate_risk", risk("proposal", { proposal: { kind: "mutation", summary: "Use password=EXAMPLE-VALUE for the demo broker." } }), {
    baseUrl: "http://127.0.0.1:8765",
    timeoutMs: 1000,
    fetchImpl: fake.fetchImpl,
  });
  assert.equal(reply.sent, false);
  assert.equal(fake.calls.length, 0);
  assert.equal(reply.envelope.result.verdict, "block");
  assert.ok(rulesOf(reply.envelope).includes("ksre:forbidden-operation/credential-in-arguments"));
});

test("the echo check reads the proposal and the context, and leaves the passed-through deterministic_result alone", async () => {
  const violation = {
    code: "ksre:violation-category/unsatisfiable-config",
    category: "ksre:violation-category/unsatisfiable-config",
    rule: "ksre:config-invariant/min-isr-exceeds-replication-factor",
    message: REJECTED,
  };
  const waiting = { ...violation, code: "ksre:violation-category/missing-precondition", category: "ksre:violation-category/missing-precondition", rule: "verifier:rule/judge-not-enabled", message: "The optional risk judge is not enabled in this service." };
  const args = risk("proposal", {
    deterministic_result: given("proposal", { verdict: "repair", deterministic_verdict: "repair", claim_status: "cited", violations: [violation] }),
    context: { notes: ["A rolling upgrade finished an hour ago."], telemetry: [{ name: "urp_count", value: 0 }] },
  });
  const passedThrough = riskEnvelope({ verdict: "repair", violations: [violation, waiting] });
  const accepted = await ask(args, passedThrough);
  assert.deepEqual(accepted.envelope, passedThrough, "the message of the given result may come back");
  const proposalEcho = riskEnvelope({ verdict: "repair", violations: [{ ...waiting, message: SUMMARY }] });
  const noteEcho = riskEnvelope({ verdict: "repair", violations: [{ ...waiting, message: "A rolling upgrade finished an hour ago." }] });
  for (const body of [proposalEcho, noteEcho]) {
    const reply = await ask(args, body);
    assert.deepEqual(rulesOf(reply.envelope), ["verifier:rule/evaluation-error"]);
    assert.equal(reply.envelope.result.verdict, "repair");
  }
});

test("the synthetic marker and a private key are refused anywhere in the reply", async () => {
  const waiting = riskEnvelope().result.violations[0];
  for (const text of ["SYNTHETIC-SECRET-MARKER-abc123", "-----BEGIN PRIVATE KEY-----"]) {
    const body = riskEnvelope({ verdict: "repair", violations: [{ ...waiting, message: text }] });
    const reply = await ask(risk("proposal"), body);
    assert.deepEqual(rulesOf(reply.envelope), ["verifier:rule/evaluation-error"], text);
    assert.equal(JSON.stringify(reply.envelope).includes(text), false, text);
  }
});

test("the time budget is the normal timeout plus the judge budget, and only for evaluate_risk", async () => {
  assert.equal(DEFAULT_JUDGE_TIMEOUT_MS, 2000);
  assert.equal(resolveJudgeTimeout(), DEFAULT_JUDGE_TIMEOUT_MS);
  assert.equal(resolveJudgeTimeout({}), DEFAULT_JUDGE_TIMEOUT_MS);
  for (const value of [50, 300, 2000, 30000]) assert.equal(resolveJudgeTimeout({ judgeTimeoutMs: value }), value);
  for (const value of [49, 30001, 0, -1, 2.5, "500", "", null, NaN, Infinity, [500]]) {
    assert.equal(resolveJudgeTimeout({ judgeTimeoutMs: value }), DEFAULT_JUDGE_TIMEOUT_MS, String(value));
  }
  const hang = () => (url, init) => new Promise((resolve, reject) => {
    init.signal.addEventListener("abort", () => reject(init.signal.reason));
  });
  const started = Date.now();
  const slow = await callVerifier("evaluate_risk", risk("proposal"), { baseUrl: "http://127.0.0.1:8765", timeoutMs: 100, judgeTimeoutMs: 400, fetchImpl: hang() });
  const slowMs = Date.now() - started;
  assert.ok(slowMs >= 450, `evaluate_risk waited ${slowMs} ms, which is less than 100 + 400`);
  assert.deepEqual(rulesOf(slow.envelope), ["verifier:rule/evaluation-timeout"]);
  const other = Date.now();
  const quick = await callVerifier("check_command", { command: ["kubectl", "get", "pods"], gate_context: "tool-execution" }, { baseUrl: "http://127.0.0.1:8765", timeoutMs: 100, judgeTimeoutMs: 400, fetchImpl: hang() });
  const quickMs = Date.now() - other;
  assert.ok(quickMs < slowMs, `another tool waited ${quickMs} ms`);
  assert.deepEqual(rulesOf(quick.envelope), ["verifier:rule/evaluation-timeout"]);
});

test("the checks of the other tools are the ones they had", async () => {
  const args = { command: ["kubectl", "get", "pods", "-n", "kafka"], gate_context: "tool-execution" };
  const good = passEnvelope("check_command", "tool-execution");
  assert.equal((await callVerifier("check_command", args, { baseUrl: "http://127.0.0.1:8765", timeoutMs: 1000, fetchImpl: replying(good).fetchImpl })).envelope.result.verdict, "pass");
  const raised = copy(good, (b) => { b.result.verdict = "escalate"; b.details = { judge: riskEnvelope().details.judge }; b.result.judge = { action: "escalate", note: "judge-escalation" }; });
  const missing = copy(good, (b) => { delete b.result.claim_status; delete b.result.quarantined; });
  for (const body of [raised, missing]) {
    const reply = await callVerifier("check_command", args, { baseUrl: "http://127.0.0.1:8765", timeoutMs: 1000, fetchImpl: replying(body).fetchImpl });
    assert.equal(reply.envelope.result.verdict, "block");
    assert.deepEqual(rulesOf(reply.envelope), ["verifier:rule/evaluation-error"]);
  }
});

test("a fake service answers evaluate_risk over real HTTP on loopback", async () => {
  const fixture = await startFixture({ risk: (body) => riskEnvelope({ gate: body.gate_context, verdict: body.gate_context === "proposal" ? "repair" : "block" }) });
  try {
    for (const gate of GATES) {
      const reply = await callVerifier("evaluate_risk", risk(gate), { baseUrl: fixture.url, timeoutMs: 2000 });
      assert.equal(reply.status, 200);
      assert.equal(reply.envelope.result.verdict, gate === "proposal" ? "repair" : "block");
      assert.deepEqual(rulesOf(reply.envelope), ["verifier:rule/judge-not-enabled"]);
      assert.equal(reply.envelope.details.judge.status, "not-enabled");
    }
    assert.deepEqual(fixture.requests.map((item) => item.url), ["/v1/evaluate-risk", "/v1/evaluate-risk"]);
  } finally {
    await fixture.close();
  }
});
