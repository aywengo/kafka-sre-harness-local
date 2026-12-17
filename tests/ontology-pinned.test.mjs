// Live checks of ontology 0.4.0 against the real pinned verifier on loopback.
// Every test here asks the service that tests/pinned-verifier.mjs starts from
// the configured commit. A service that does not start fails the file. Nothing
// here skips, and nothing here is a stand-in.
//
// The requests are the service's own fixture cases, copied unchanged into
// tests/fixtures/verifier-pinned-cases.json, so each expectation is the
// contract's and not this repository's reading of it.
//
// One outcome is not reachable from the real service: approval-required. The
// pinned ontology data gives the service no action whose deterministic
// preconditions can all pass while a human approval is outstanding, so it never
// answers escalate with details.requires_human_approval true. The last test of
// this file shows what it answers for the actions that need an approval. The
// escalate path itself is covered with a written envelope in
// tests/verifier-outcomes.test.mjs, which is not a live test.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, readFile } from "node:fs/promises";
import { rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test, { after, before, describe } from "node:test";
import { fileURLToPath } from "node:url";
import { enforceShell, listEnvironments } from "../src/environments.mjs";
import { preconditionLines, preconditionOutcome } from "../src/evidence.mjs";
import { ONTOLOGY_PIN } from "../src/ontology-pin.mjs";
import { enforceShellWithVerifier, verifyGatedCommand } from "../src/verifier-execution.mjs";
import { proposalsAreQuarantined, reviewVisibleText } from "../src/verifier-proposals.mjs";
import { isRetryableCheck, requiredCheckLabel, requiredReadOnlyCheck, safeFindings } from "../src/verifier-repair.mjs";
import { VERIFIER_COMMIT, callVerifier, evidenceOutcome, formatVerifierReason, permitsExecution, verdictOf } from "../src/verifier.mjs";
import { startPinnedVerifier } from "./pinned-verifier.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const FILE = JSON.parse(await readFile(path.join(root, "tests", "fixtures", "verifier-pinned-cases.json"), "utf8"));
const CASES = new Map(FILE.cases.map((item) => [item.id, item]));
const scratch = await mkdtemp(path.join(tmpdir(), "kafka-sre-pinned-"));
process.on("exit", () => rmSync(scratch, { recursive: true, force: true }));

const MISSING = "ksre:violation-category/missing-precondition";
const FAILED = "ksre:violation-category/precondition-failed";
const OWNERSHIP = "ksre:violation-category/ownership-violation";
const R4 = "ksre:ownership-invariant/R4";
const R5 = "ksre:ownership-invariant/R5";
const KAFKA_CR = "ksre:resource/strimzi-kafka-cr";
const NODEPOOL_CR = "ksre:resource/strimzi-nodepool-cr";
const ISR = "ksre:collector/inspect-isr-status";
const ABSTAIN = /Insufficient live evidence/;

let service;
let options;

// One suite, so the service is started once for these tests and stopped after
// the last of them, also when tests/index.js runs this file beside the others.
describe("ontology 0.4.0 against the pinned verifier", () => {

before(async () => {
  service = await startPinnedVerifier();
  options = { baseUrl: service.url, timeoutMs: 15000 };
}, { timeout: 400000 });

after(() => {
  service?.stop();
});

// "@now-60s" becomes the time of the call less 60 seconds, as the fixture file says.
function atSendTime(value) {
  if (typeof value === "string") {
    const found = /^@now([+-][0-9]+)s$/.exec(value);
    return found ? new Date(Date.now() + Number(found[1]) * 1000).toISOString().replace(/\.\d{3}Z$/, "Z") : value;
  }
  if (Array.isArray(value)) return value.map(atSendTime);
  if (value && typeof value === "object") return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, atSendTime(item)]));
  return value;
}

function fixture(id) {
  const found = CASES.get(id);
  assert.ok(found, `${id} is in tests/fixtures/verifier-pinned-cases.json`);
  return found;
}

async function ask(id, change) {
  const item = fixture(id);
  const args = atSendTime(structuredClone(item.arguments));
  if (change) change(args);
  const reply = await callVerifier(item.tool, args, options);
  assert.equal(reply.sent, true, id);
  assert.equal(reply.status, 200, id);
  return { item, reply, envelope: reply.envelope, result: reply.envelope.result, details: reply.envelope.details ?? {} };
}

const outcomeOf = (envelope) => evidenceOutcome(verdictOf(envelope), envelope);

test("the fixture file is the one of the configured verifier and ontology", () => {
  assert.equal(FILE.verifier_commit, VERIFIER_COMMIT);
  assert.equal(FILE.ontology_version, ONTOLOGY_PIN.version);
  assert.equal(FILE.bundle_digest, ONTOLOGY_PIN.bundle_digest);
  assert.equal(FILE.cases.length, CASES.size);
  assert.ok(CASES.size >= 22);
});

test("the pinned service answers as the configured ontology identity: 0.4.0, unreleased commit, same bundle digest", async () => {
  const { reply, envelope, result } = await ask("KSV1-CM-027");
  // The digest the service computed from the bundle it installed is the configured one.
  assert.deepEqual(envelope.ontology, { ...ONTOLOGY_PIN });
  assert.equal(Object.hasOwn(envelope.ontology, "release_tag"), true);
  assert.equal(envelope.ontology.release_tag, null);
  assert.equal(result.contract_version, "0.4.0");
  assert.equal(result.bundle_digest, ONTOLOGY_PIN.bundle_digest);
  assert.deepEqual(reply.service, { pin_status: "unreleased-commit", release_tag: null, stale: false });
  assert.equal(result.failure_mode, undefined);
  // The request carried the pin, whatever the caller sent.
  assert.equal(reply.request.expected_ontology_version, "0.4.0");
  assert.equal(reply.request.expected_bundle_digest, ONTOLOGY_PIN.bundle_digest);
  assert.equal(envelope.grants_write_authority, false);
});

test("every copied fixture case gets the verdict, codes, rules and claim status the contract names", async () => {
  for (const id of CASES.keys()) {
    const { item, envelope, result, details } = await ask(id);
    const expect = item.expect;
    assert.equal(envelope.tool, item.tool, id);
    assert.equal(result.verdict, expect.verdict, id);
    assert.equal(result.deterministic_verdict, expect.verdict, id);
    assert.deepEqual(result.violations.map((entry) => entry.code), expect.violation_codes, id);
    assert.deepEqual(result.violations.map((entry) => entry.rule), expect.rules, id);
    assert.equal(result.claim_status, expect.claim_status, id);
    assert.equal(result.quarantined, expect.quarantined, id);
    assert.equal(result.failure_mode ?? null, expect.failure_mode, id);
    assert.equal(envelope.grants_write_authority, false, id);
    if (Object.hasOwn(expect, "redirect_target")) {
      const targets = result.violations.filter((entry) => Object.hasOwn(entry, "redirect_target")).map((entry) => entry.redirect_target);
      assert.deepEqual(targets, expect.redirect_target === null ? [] : [expect.redirect_target], id);
    }
    if (Object.hasOwn(expect, "missing_collectors")) assert.deepEqual(details.missing_collectors, expect.missing_collectors, id);
    if (Object.hasOwn(expect, "ownership_owner")) assert.equal(details.ownership.owner, expect.ownership_owner, id);
    // Only a tool-execution pass may run, and the service never grants a write.
    assert.equal(permitsExecution(envelope), expect.verdict === "pass" && result.gate_context === "tool-execution", id);
  }
});

test("precondition-failed: a precondition observed to fail is observed, and no read-only check is asked for", async () => {
  for (const [id, verdict, gate] of [["KSV1-CA-003", "block", "tool-execution"], ["KSV1-CA-136", "repair", "proposal"]]) {
    const { envelope, result, details } = await ask(id);
    assert.equal(result.verdict, verdict, id);
    assert.equal(result.gate_context, gate, id);
    assert.equal(result.claim_status, "observed", id);
    assert.deepEqual(result.violations.map((entry) => [entry.code, entry.rule]), [[FAILED, "verifier:rule/precondition-failed"]], id);
    assert.ok(details.failed_precondition_count >= 1, id);
    assert.deepEqual(details.missing_collectors, [], id);
    assert.equal(details.requires_human_approval, false, id);

    assert.equal(outcomeOf(envelope), "observed-failure", id);
    assert.equal(permitsExecution(envelope), false, id);
    assert.equal(isRetryableCheck(verdictOf(envelope)), false, id);
    assert.equal(requiredCheckLabel(verdictOf(envelope), envelope), "Observed precondition failure", id);
    const sentence = requiredReadOnlyCheck("command", verdictOf(envelope), envelope);
    assert.match(sentence, /^No read-only check is missing: /, id);
    assert.doesNotMatch(sentence, ABSTAIN, id);
    const reason = formatVerifierReason(envelope);
    assert.match(reason, new RegExp(`^Verifier verdict ${verdict}\\. Claim status observed\\.`), id);
    assert.match(reason, /No read-only check is missing\.$/, id);
    const lines = preconditionLines(envelope);
    assert.equal(lines.length, 1, id);
    assert.match(lines[0], /^Observed: a precondition was evaluated from the supplied evidence and does not hold/, id);
    assert.doesNotMatch(lines.join("\n"), ABSTAIN, id);
  }
});

test("mixed evidence: both violations keep their code and rule, and the result as a whole is unverified", async () => {
  const { envelope, result, details } = await ask("KSV1-CA-137");
  assert.equal(result.verdict, "block");
  assert.equal(result.claim_status, "unverified");
  assert.deepEqual(result.violations.map((entry) => [entry.code, entry.rule]), [
    [MISSING, "verifier:rule/missing-precondition"],
    [FAILED, "verifier:rule/precondition-failed"],
  ]);
  assert.ok(details.failed_precondition_count >= 1);
  assert.ok(details.unverified_precondition_count >= 1);

  assert.equal(outcomeOf(envelope), "mixed");
  assert.equal(permitsExecution(envelope), false);
  assert.equal(isRetryableCheck(verdictOf(envelope)), false);
  const reason = formatVerifierReason(envelope);
  assert.match(reason, /Claim status unverified\./);
  assert.match(reason, /Violation codes: ksre:violation-category\/missing-precondition, ksre:violation-category\/precondition-failed\./);
  assert.match(reason, /Rules: verifier:rule\/missing-precondition, verifier:rule\/precondition-failed\./);
  assert.match(reason, /so the result as a whole is unverified\.$/);
  const found = preconditionOutcome(envelope);
  assert.equal(found.outcome, "mixed");
  assert.equal(found.claimStatus, "unverified");
  assert.deepEqual(found.observed, [{ code: FAILED, rule: "verifier:rule/precondition-failed" }]);
  assert.deepEqual(found.missing, [{ code: MISSING, rule: "verifier:rule/missing-precondition" }]);
  const lines = preconditionLines(envelope);
  assert.deepEqual(lines.map((line) => line.split(":")[0]), ["Observed", "Not checked", "Claim status unverified"]);
  assert.match(lines[1], ABSTAIN);
  // The sentence keeps the missing check and adds the observed failure.
  assert.match(requiredReadOnlyCheck("command", verdictOf(envelope), envelope), /Separately, a precondition was evaluated .* observed not to hold/);
  assert.equal(requiredCheckLabel(verdictOf(envelope), envelope), "Required read-only check");
});

test("kafka_cluster binding: evidence of another Kafka cluster is not evidence, and the action fails closed", async () => {
  // The baseline: the same action with evidence of its own Kafka cluster passes.
  const baseline = await ask("KSV1-CA-001");
  assert.equal(baseline.result.verdict, "pass");
  assert.equal(baseline.reply.request.target.kafka_cluster, "example-cluster");
  assert.equal(permitsExecution(baseline.envelope), true);

  // The target names another Kafka cluster than the evidence was read from.
  const crossed = await ask("KSV1-CA-001", (args) => { args.target.kafka_cluster = "other-cluster"; });
  assert.equal(crossed.result.verdict, "block");
  assert.equal(crossed.result.claim_status, "unverified");
  assert.deepEqual(crossed.result.violations.map((entry) => [entry.code, entry.rule]), [[MISSING, "verifier:rule/missing-evidence"]]);
  assert.ok(crossed.details.missing_collectors.includes(ISR));
  assert.equal(permitsExecution(crossed.envelope), false);
  assert.equal(outcomeOf(crossed.envelope), "other");
  const crossedLines = preconditionLines(crossed.envelope);
  assert.ok(crossedLines.length >= 1);
  for (const line of crossedLines) assert.match(line, /^Not checked: Insufficient live evidence — run ksre:collector\/[a-z-]+ first\. Its evidence was not supplied\.$/);

  // The service's own cross-cluster cases: ISR evidence of another Kafka cluster is ignored on both gates.
  for (const [id, verdict] of [["KSV1-CA-019", "block"], ["KSV1-CA-128", "block"], ["KSV1-CA-129", "repair"], ["KSV1-CA-134", "block"]]) {
    const { envelope, result, details } = await ask(id);
    assert.equal(result.verdict, verdict, id);
    assert.equal(result.claim_status, "unverified", id);
    assert.deepEqual(result.violations.map((entry) => entry.rule), ["verifier:rule/missing-evidence"], id);
    assert.ok(details.missing_collectors.includes(ISR), id);
    assert.equal(permitsExecution(envelope), false, id);
    assert.ok(preconditionLines(envelope).includes(`Not checked: Insufficient live evidence — run ${ISR} first. Its evidence was not supplied.`), id);
  }

  // A bad state of another Kafka cluster does not fail this one either: it is ignored, not counted.
  const ignored = await ask("KSV1-CA-130");
  assert.equal(ignored.result.verdict, "pass");
  assert.equal(ignored.result.claim_status, "observed");

  // Without kafka_cluster the request is refused: there is nothing to bind the evidence to.
  const unbound = await ask("KSV1-CA-018");
  assert.equal(unbound.reply.request.target.kafka_cluster, undefined);
  assert.equal(unbound.result.verdict, "block");
  assert.equal(unbound.result.claim_status, "unverified");
  assert.deepEqual(unbound.result.violations.map((entry) => entry.rule), ["verifier:rule/malformed-payload"]);
  assert.equal(unbound.result.violations[0].subject, "/target/kafka_cluster");
  assert.equal(permitsExecution(unbound.envelope), false);
  // A malformed request is not a missing read-only check, so no such line is written.
  assert.deepEqual(preconditionLines(unbound.envelope), []);
  const dropped = await ask("KSV1-CA-001", (args) => { delete args.target.kafka_cluster; });
  assert.equal(dropped.result.verdict, "block");
  assert.deepEqual(dropped.result.violations.map((entry) => entry.rule), ["verifier:rule/malformed-payload"]);
  // A name that is not a DNS-1123 label is refused the same way.
  const shaped = await ask("KSV1-CA-001", (args) => { args.target.kafka_cluster = "Example_Cluster"; });
  assert.notEqual(shaped.result.verdict, "pass");
  assert.equal(shaped.result.claim_status, "unverified");
  assert.equal(permitsExecution(shaped.envelope), false);
});

test("R4 and R5 from the service: a StatefulSet goes to the Kafka custom resource and a StrimziPodSet to its owner", async () => {
  // check_command, check_manifest and check_action each name the invariant.
  const redirects = [
    ["KSV1-CM-023", R4, KAFKA_CR, "cited"],
    ["KSV1-MF-020", R4, KAFKA_CR, "cited"],
    ["KSV1-CA-126", R4, KAFKA_CR, "observed"],
    ["KSV1-CM-025", R5, NODEPOOL_CR, "cited"],
    ["KSV1-CM-026", R5, KAFKA_CR, "cited"],
    ["KSV1-CA-124", R5, NODEPOOL_CR, "observed"],
  ];
  for (const [id, invariant, target, claim] of redirects) {
    const { envelope, result } = await ask(id);
    assert.equal(result.verdict, "repair", id);
    assert.equal(result.claim_status, claim, id);
    assert.deepEqual(result.violations.map((entry) => [entry.code, entry.rule, entry.redirect_target]), [[OWNERSHIP, invariant, target]], id);
    assert.equal(permitsExecution(envelope), false, id);
    // An ownership violation is not a retry for a model, and it is not a precondition outcome.
    assert.equal(outcomeOf(envelope), "other", id);
    assert.deepEqual(preconditionLines(envelope), [], id);
    if (envelope.tool !== "check_action") {
      const sentence = requiredReadOnlyCheck("command", { ...verdictOf(envelope), findings: safeFindings(envelope) }, envelope);
      assert.match(sentence, new RegExp(`The change belongs to ${target}\\. Read that owner first\\.$`), id);
    }
  }
  // A StrimziPodSet with no parent named is still R5, with no target to redirect to.
  for (const id of ["KSV1-CM-024", "KSV1-MF-017"]) {
    const { result } = await ask(id);
    assert.equal(result.verdict, "repair", id);
    assert.deepEqual(result.violations.map((entry) => [entry.code, entry.rule]), [[OWNERSHIP, R5]], id);
    assert.equal(result.violations.some((entry) => Object.hasOwn(entry, "redirect_target")), false, id);
  }
  // A StatefulSet whose reconciler was not observed is not R4: its owner is unresolved, and it is blocked.
  const unresolved = await ask("KSV1-CM-022");
  assert.equal(unresolved.result.verdict, "block");
  assert.equal(unresolved.result.claim_status, "unverified");
  assert.deepEqual(unresolved.result.violations.map((entry) => [entry.code, entry.rule]), [[MISSING, "verifier:rule/ownership-unresolved"]]);
  // A StatefulSet another controller reconciles is not Strimzi's, and the command passes.
  const foreign = await ask("KSV1-CM-027");
  assert.equal(foreign.result.verdict, "pass");
});

const NOW = new Date("2026-12-02T00:00:00Z");
const ENVS = listEnvironments({ environments: [{ name: "pinned-ask", trust: "ask", kubeContext: "ctx-pinned-ask", namespace: "kafka", ownership: { verifiedAt: "2026-12-01", gitopsManaged: false } }] });
const SCALE_STS = "kubectl --context ctx-pinned-ask -n kafka scale sts/example-cluster-kafka --replicas=2";
const DELETE_SPS = "kubectl --context ctx-pinned-ask -n kafka delete strimzipodset example-cluster-broker";

test("R4 and R5 in the harness: the write gate redirects first, and the service refuses the same command on its own", async () => {
  // The write gate answers before the verifier is asked.
  const local = [[SCALE_STS, R4, /Kafka custom resource/], [DELETE_SPS, R5, /KafkaNodePool/]];
  for (const [command, invariant, owner] of local) {
    const plain = enforceShell(command, ENVS, { now: NOW });
    const gated = await enforceShellWithVerifier(command, ENVS, { now: NOW, ...options });
    for (const decision of [plain, gated]) {
      assert.equal(decision.action, "redirect", command);
      assert.equal(decision.redirect.invariant, invariant, command);
      assert.match(decision.redirect.target, owner, command);
      assert.equal(decision.verifier, undefined, command);
    }
  }
  // Asked directly, the service does not let either run. The harness sends no reconciler evidence,
  // so a StatefulSet is unresolved (a block), and a StrimziPodSet is R5.
  const sts = await verifyGatedCommand(SCALE_STS, { ...options, gateContext: "tool-execution" });
  assert.equal(sts.checked, true);
  assert.equal(sts.sent, true);
  assert.equal(sts.execute, false);
  assert.equal(sts.verdict, "block");
  assert.deepEqual(sts.rules, ["verifier:rule/ownership-unresolved"]);
  const sps = await verifyGatedCommand(DELETE_SPS, { ...options, gateContext: "tool-execution" });
  assert.equal(sps.checked, true);
  assert.equal(sps.execute, false);
  assert.equal(sps.verdict, "repair");
  assert.deepEqual(sps.rules, [R5]);
  assert.deepEqual(sps.codes, [OWNERSHIP]);

  // In a reply, both blocks are replaced by the banner and are not left as advice.
  const text = `Scale it down:\n\n\`\`\`bash\n${SCALE_STS}\n\`\`\`\n\nOr remove the set:\n\n\`\`\`bash\n${DELETE_SPS}\n\`\`\`\n`;
  const reviewed = await reviewVisibleText(text, { ...options, gateContext: "proposal" });
  assert.equal(reviewed.checks.length, 2);
  assert.deepEqual(reviewed.checks.map((check) => check.rules), [["verifier:rule/ownership-unresolved"], [R5]]);
  assert.deepEqual(reviewed.checks.map((check) => check.verdict), ["repair", "repair"]);
  assert.equal(proposalsAreQuarantined(reviewed.text), true);
  assert.equal(reviewed.text.includes("```"), false);
  assert.match(reviewed.text, /ksre:ownership-invariant\/R5/);
  assert.doesNotMatch(reviewed.text, /verified and safe/);
});

// A small MCP client for the bridge, which is started against the live service.
function bridge() {
  const child = spawn(process.execPath, [path.join(root, "scripts", "verifier-mcp.mjs")], {
    env: {
      PATH: process.env.PATH,
      KAFKA_SRE_VERIFIER_URL: service.url,
      KAFKA_SRE_VERIFIER_TIMEOUT_MS: "15000",
      KAFKA_SRE_SANDBOX_WORKDIR: scratch,
    },
    stdio: ["pipe", "pipe", "pipe"],
  });
  let buffer = "";
  let next = 0;
  const pending = new Map();
  child.stdout.setEncoding("utf8");
  child.stderr.resume();
  child.stdout.on("data", (chunk) => {
    buffer += chunk;
    let index;
    while ((index = buffer.indexOf("\n")) >= 0) {
      const line = buffer.slice(0, index);
      buffer = buffer.slice(index + 1);
      if (!line.trim()) continue;
      const message = JSON.parse(line);
      const waiter = pending.get(message.id);
      if (!waiter) continue;
      pending.delete(message.id);
      waiter.resolve(message);
    }
  });
  child.on("exit", () => {
    for (const waiter of pending.values()) waiter.reject(new Error("the bridge exited"));
    pending.clear();
  });
  return {
    request(method, params) {
      next += 1;
      const id = next;
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error(`bridge ${method} timed out`)), 20000);
        pending.set(id, {
          resolve: (message) => { clearTimeout(timer); resolve(message); },
          reject: (error) => { clearTimeout(timer); reject(error); },
        });
        child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id, method, params })}\n`);
      });
    },
    close() {
      child.stdin.end();
      child.kill("SIGTERM");
    },
  };
}

test("the MCP bridge passes check_action to the service and says what was observed and what is missing", async () => {
  const session = bridge();
  try {
    await session.request("initialize", { protocolVersion: "2024-11-05", capabilities: {} });
    const call = async (id) => {
      const args = atSendTime(structuredClone(fixture(id).arguments));
      const answered = await session.request("tools/call", { name: "check_action", arguments: args });
      assert.equal(answered.error, undefined, `${id} ${JSON.stringify(answered.error)}`);
      assert.equal(answered.result.isError, false, id);
      return answered.result;
    };
    const passed = await call("KSV1-CA-001");
    assert.equal(passed.structuredContent.result.verdict, "pass");
    assert.equal(passed.content.length, 1);

    const failed = await call("KSV1-CA-003");
    assert.equal(failed.structuredContent.result.verdict, "block");
    assert.equal(failed.structuredContent.result.claim_status, "observed");
    assert.equal(failed.content.length, 2);
    assert.match(failed.content[1].text, /^Observed: a precondition was evaluated from the supplied evidence and does not hold/);
    assert.doesNotMatch(failed.content[1].text, ABSTAIN);

    const mixed = await call("KSV1-CA-137");
    assert.equal(mixed.structuredContent.result.claim_status, "unverified");
    assert.deepEqual(mixed.content[1].text.split("\n").map((line) => line.split(":")[0]), ["Observed", "Not checked", "Claim status unverified"]);

    const crossed = await call("KSV1-CA-128");
    assert.equal(crossed.structuredContent.result.verdict, "block");
    assert.equal(crossed.content[1].text, `Not checked: Insufficient live evidence — run ${ISR} first. Its evidence was not supplied.`);

    // The first content item is always the envelope itself, and it grants nothing.
    for (const result of [passed, failed, mixed, crossed]) {
      assert.deepEqual(JSON.parse(result.content[0].text), result.structuredContent);
      assert.equal(result.structuredContent.grants_write_authority, false);
    }
  } finally {
    session.close();
  }
});

test("approval-required is not reachable from the pinned service: an action that needs an approval is blocked, never escalated", async () => {
  // Deleting a broker volume needs an administrator's confirmation. The service stops at ownership.
  const pvc = await ask("KSV1-CA-030");
  assert.equal(pvc.details.action_id, "ksre:action/delete-broker-pvc");
  assert.ok(pvc.details.action_preconditions.some((text) => /confirmation/i.test(text)));
  assert.equal(pvc.result.verdict, "block");
  assert.deepEqual(pvc.result.violations.map((entry) => entry.rule), ["ksre:ownership-invariant/R2"]);
  // Deleting a topic stops at a target kind the pinned ownership model does not register.
  const topic = await ask("KSV1-CA-043");
  assert.equal(topic.details.action_id, "ksre:action/delete-topic");
  assert.equal(topic.result.verdict, "block");
  assert.deepEqual(topic.result.violations.map((entry) => entry.rule), ["verifier:rule/unregistered-resource"]);

  // No copied case, on either gate, is answered with escalate or with the approval flag.
  for (const id of CASES.keys()) {
    const { envelope, result, details } = await ask(id);
    assert.notEqual(result.verdict, "escalate", id);
    assert.equal(result.violations.some((entry) => entry.code === "ksre:violation-category/approval-required"), false, id);
    assert.notEqual(details.requires_human_approval, true, id);
    if (envelope.tool === "check_action") assert.equal(details.requires_human_approval, false, id);
    assert.notEqual(outcomeOf(envelope), "approval-required", id);
  }
});

});
