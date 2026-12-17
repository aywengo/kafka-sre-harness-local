import assert from "node:assert/strict";
import { mkdtemp, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import "./option-eval-fixture.mjs";
import writeGate, { formatAskChoiceList as gateChoiceList, scoreAskChoices as gateScoreChoices, scoreAskOptions as gateScoreOptions } from "../.pi/extensions/write-gate.js";
import { listEnvironments } from "../src/environments.mjs";
import { decideProposal, renderJson, renderPreview } from "../src/gitops.mjs";
import {
  BACKENDS,
  INFO_GAIN_BAND,
  RISK_BANDS,
  RISK_PROBES,
  SOLVES_BANDS,
  SOLVES_PROBES,
  deterministicRiskFloor,
  epistemicSolvesBounds,
  formatAskChoiceList,
  formatAskOptionScore,
  riskBand,
  scoreAskChoices,
  scoreAskOption,
  scoreAskOptions,
  solvesBand,
  yesProbability,
} from "../src/option-scorer.mjs";
import { scrubText } from "../src/scrub.mjs";
import { NOW, PATH_IN_REPO, environments, topic } from "./gitops-fixture.mjs";
import { startFixture } from "./verifier-fixture.mjs";

// No test here reaches a model. Every backend call goes to a stub fetch or to a
// server this file starts on 127.0.0.1.

const DASH = "—";
// A value shaped like a credential, built when the test runs so no literal sits in the file.
const VALUE = Array.from({ length: 24 }, (_, i) => String.fromCharCode(97 + (i % 26))).join("");
const SECRET_WORD = ["pass", "word"].join("");
const TOKEN_FLAG = `--${["to", "ken"].join("")}`;
const REMOTE = "https://scorer.invalid/v1";
const LOCAL = "http://127.0.0.1:9/v1";

const DELETE_POD = "kubectl --context kind-lab -n kafka delete pod lab-broker-0";
const DELETE_TOPIC = "kubectl --context kind-lab -n kafka delete kafkatopic orders";
const SCHEMA_FINDING = "Schema Registry rejects the new schema: subject orders-value has BACKWARD compatibility.";

const isRiskQuestion = (text) => RISK_PROBES.some((probe) => text.includes(probe.question));

function logprobBody(pYes) {
  return { choices: [{ logprobs: { content: [{ token: "Yes", top_logprobs: [{ token: "Yes", logprob: Math.log(pYes) }, { token: "No", logprob: Math.log(1 - pYes) }] }] } }] };
}

// A stub of /chat/completions. pick(question) is the probability of Yes it claims.
function logprobStub(pick) {
  const calls = [];
  const fetchImpl = async (url, init) => {
    const body = JSON.parse(init.body);
    calls.push({ url: String(url), body, headers: init.headers, signal: init.signal });
    const answer = pick(body.messages[1].content);
    return { status: 200, json: async () => (typeof answer === "number" ? logprobBody(answer) : answer) };
  };
  return { calls, fetchImpl };
}

// A stub of the Jev adapter. pick(id) is the probability of Yes for that probe.
function jevStub(pick) {
  const calls = [];
  const fetchImpl = async (url, init) => {
    const body = JSON.parse(init.body);
    calls.push({ url: String(url), body });
    return { status: 200, text: async () => JSON.stringify({ scores: Object.fromEntries(body.probes.map((probe) => [probe.id, pick(probe.id)])) }) };
  };
  return { calls, fetchImpl };
}

const riskIds = new Set(RISK_PROBES.map((probe) => probe.id));

// ---- 1. the risk floor

test("the bands cover 0 to 100 and name every percentage", () => {
  assert.deepEqual(RISK_BANDS.map((entry) => entry.band), ["CRITICAL", "HIGH", "MEDIUM", "LOW", "NONE"]);
  assert.deepEqual(SOLVES_BANDS.map((entry) => entry.band), ["HIGH", "LIKELY", "PARTIAL", "UNCERTAIN", "NONE"]);
  assert.deepEqual(BACKENDS, ["deterministic", "local-logprobs", "jev"]);
  assert.deepEqual([0, 1, 29, 30, 59, 60, 84, 85, 100].map(riskBand), ["NONE", "LOW", "LOW", "MEDIUM", "MEDIUM", "HIGH", "HIGH", "CRITICAL", "CRITICAL"]);
  assert.deepEqual([0, 15, 16, 35, 36, 65, 66, 85, 86, 100].map(solvesBand), ["NONE", "NONE", "UNCERTAIN", "UNCERTAIN", "PARTIAL", "PARTIAL", "LIKELY", "LIKELY", "HIGH", "HIGH"]);
  assert.equal(riskBand(Number.NaN), "NONE");
});

test("a refused option is 100% CRITICAL and hard blocked, whatever else it holds", () => {
  for (const decisionAction of ["deny", "block", "redirect"]) {
    for (const option of [{ decisionAction }, { decisionAction, command: "kubectl get pods" }, { decisionAction, kind: "gitops-proposal", manifest: topic(3) }, { decisionAction, readOnly: true }]) {
      const floor = deterministicRiskFloor(option);
      assert.deepEqual([floor.floorPercent, floor.band, floor.hardBlocked, floor.hardReadOnly], [100, "CRITICAL", true, false], JSON.stringify(option));
    }
  }
  assert.equal(deterministicRiskFloor({ command: "kubectl get pods" }, { decisionAction: "deny" }).hardBlocked, true, "the word may come with the context");
  // A command the gate blocks outright is refused too, with no word given.
  assert.equal(deterministicRiskFloor({ command: "kubectl get secret demo-user" }).floorPercent, 100);
  assert.equal(deterministicRiskFloor({ command: "kubectl get pods; kubectl delete pod x" }).hardBlocked, true);
  assert.equal(deterministicRiskFloor({ toolName: "mcp__kube__get_secret", input: {} }).hardBlocked, true);
});

test("a verified read is 0% NONE and hard read-only", () => {
  const reads = [
    { command: "kubectl --context kind-lab -n kafka get pods" },
    { command: ["kubectl", "get", "kafkatopic", "-n", "kafka"] },
    { command: "kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders" },
    { command: "helm status demo" },
    { toolName: "mcp__schema_registry__get_schema", input: { subject: "orders-value" } },
    { toolName: "read", input: { path: "README.md" } },
    { kind: "read" },
    { readOnly: true },
    { action: "diagnose" },
    { kind: "diagnose", command: "kubectl get pods" },
  ];
  for (const option of reads) {
    assert.deepEqual(deterministicRiskFloor(option), { floorPercent: 0, band: "NONE", driver: "Read-only inspection; no cluster or config mutation.", hardReadOnly: true, hardBlocked: false }, JSON.stringify(option));
  }
});

test("a caller cannot declare a change read-only, and a program the gate does not cover is not a read", () => {
  assert.equal(deterministicRiskFloor({ readOnly: true, command: DELETE_TOPIC }).floorPercent, 85);
  assert.equal(deterministicRiskFloor({ kind: "read", command: DELETE_POD }).hardReadOnly, false);
  assert.equal(deterministicRiskFloor({ kind: "diagnose", toolName: "mcp__schema_registry__delete_subject", input: {} }).hardReadOnly, false);
  assert.equal(deterministicRiskFloor({ readOnly: true, kind: "gitops-proposal" }).floorPercent, 20);
  const other = deterministicRiskFloor({ command: "rm -rf build" });
  assert.deepEqual([other.floorPercent, other.band, other.hardReadOnly], [35, "MEDIUM", false]);
  // A caller's word does not make a concrete command a read. Only the policy does.
  for (const claim of [{ readOnly: true }, { kind: "read" }, { action: "diagnose" }, { decisionAction: "read" }]) {
    for (const command of ["ls -la", "rm -rf build", "curl -X DELETE http://127.0.0.1:9/x"]) {
      const floor = deterministicRiskFloor({ ...claim, command });
      assert.deepEqual([floor.floorPercent, floor.band, floor.hardReadOnly], [35, "MEDIUM", false], `${JSON.stringify(claim)} ${command}`);
    }
  }
  // A command that is not text or a list of words cannot be classified.
  for (const command of [42, { verb: "get" }, ["kubectl", 7], [["kubectl", "get"]], true]) {
    const floor = deterministicRiskFloor({ readOnly: true, command });
    assert.deepEqual([floor.floorPercent, floor.band, floor.hardReadOnly, floor.hardBlocked], [65, "HIGH", false, false], JSON.stringify(command));
  }
  // An empty command is one the gate blocks, so it is refused and never read as "no command".
  for (const command of ["", "   ", []]) {
    assert.equal(deterministicRiskFloor({ readOnly: true, command }).hardBlocked, true, JSON.stringify(command));
  }
  // With no operation at all, a read needs a claim that nothing else on the option contradicts.
  for (const option of [{ decisionAction: "ask", readOnly: true }, { action: "ask", kind: "read" }, { kind: "read", readOnly: false }, { action: "diagnose", decisionAction: "ask" }]) {
    const floor = deterministicRiskFloor(option);
    assert.deepEqual([floor.floorPercent, floor.hardReadOnly], [35, false], JSON.stringify(option));
  }
  assert.equal(deterministicRiskFloor({ readOnly: true }, { decisionAction: "ask" }).hardReadOnly, false);
  assert.equal(deterministicRiskFloor({ decisionAction: "allow", readOnly: true }).hardReadOnly, true);
});

test("a refusal in any action field wins over every other field", () => {
  const rows = [
    [{ action: "read", command: "kubectl get pods" }, { decisionAction: "deny" }],
    [{ decisionAction: "block", action: "read" }, {}],
    [{ decisionAction: "allow", action: "redirect", command: "kubectl get pods" }, {}],
    [{ decisionAction: "ask", action: "diagnose", readOnly: true }, { decisionAction: "block" }],
    [{ action: "read", kind: "read", readOnly: true }, { decisionAction: "redirect" }],
    [{ decisionAction: "allow", kind: "gitops-proposal", manifest: topic(3) }, { decisionAction: "deny" }],
    [{ decisionAction: "read", toolName: "read", input: { path: "a" } }, { decisionAction: "deny" }],
  ];
  for (const [option, context] of rows) {
    const floor = deterministicRiskFloor(option, context);
    assert.deepEqual([floor.floorPercent, floor.band, floor.hardBlocked, floor.hardReadOnly], [100, "CRITICAL", true, false], JSON.stringify([option, context]));
    const bounds = epistemicSolvesBounds(option, context);
    assert.deepEqual([bounds.ceilingPercent, bounds.baselinePercent], [0, 0]);
  }
});

test("an option that carries more than one operation is scored on all of them, at 65% or more", () => {
  const read = "kubectl -n kafka get pods";
  const rows = [
    ["a proposal with a delete command", { kind: "gitops-proposal", manifest: topic(3), command: DELETE_TOPIC }, 85],
    ["a proposal with a read command", { kind: "gitops-proposal", manifest: topic(3), command: read }, 65],
    ["a proposal with a delete tool", { kind: "gitops-proposal", toolName: "mcp__schema_registry__delete_subject", input: {} }, 65],
    ["a manifest beside a read, with no kind", { manifest: topic(3), command: read, readOnly: true }, 65],
    ["a diff beside a read tool", { diff: "+a\n", toolName: "read", input: { path: "a" } }, 65],
    ["a read command with a read tool", { command: read, toolName: "read", kind: "read" }, 65],
    ["a read command with a file tool", { command: read, toolName: "edit", input: { path: "a" } }, 65],
    ["an annotate with a delete tool", { command: "kubectl -n kafka annotate pod x a=b", toolName: "mcp__schema_registry__delete_subject" }, 65],
    ["a hazard in the manifest beside a read", { kind: "gitops-proposal", manifest: `${topic(3)}    unclean.leader.election.enable: true\n`, command: read }, 90],
    ["all three", { kind: "gitops-proposal", manifest: topic(3), command: DELETE_POD, toolName: "write" }, 65],
  ];
  for (const [label, option, percent] of rows) {
    const floor = deterministicRiskFloor(option);
    assert.deepEqual([floor.floorPercent, floor.hardReadOnly, floor.hardBlocked], [percent, false, false], label);
    assert.equal(floor.floorPercent >= 65, true, label);
    assert.equal(epistemicSolvesBounds(option).isDiagnostic, false, label);
  }
  assert.equal(deterministicRiskFloor(rows[1][1]).driver, "Conflicting operation shapes on one option; scored conservatively.");
  // One operation the gate blocks refuses the whole option.
  for (const option of [
    { kind: "gitops-proposal", manifest: topic(3), command: "kubectl get secret demo-user" },
    { command: read, toolName: "mcp__kube__get_secret", input: {} },
    { toolName: "read", command: "kubectl get pods; kubectl delete pod x" },
  ]) {
    assert.deepEqual([deterministicRiskFloor(option).floorPercent, deterministicRiskFloor(option).hardBlocked], [100, true], JSON.stringify(Object.keys(option)));
  }
});

test("a find that deletes, writes a file or runs a program the gate did not see is not a read", () => {
  assert.equal(deterministicRiskFloor({ command: ["find", ".", "-name", "x.yaml", "-exec", "kubectl", "get", "pods", ";"] }).hardReadOnly, true, "one gated read and nothing else");
  for (const extra of [["-delete"], ["-fprint", "out.txt"], ["-fls", "out.txt"], ["-fprint0", "out.txt"], ["-fprintf", "out.txt", "%p"], ["-exec", "rm", "{}", ";"], ["-execdir", "rm", "{}", ";"], ["-ok", "rm", "{}", ";"], ["-okdir", "rm", "{}", ";"]]) {
    const floor = deterministicRiskFloor({ readOnly: true, command: ["find", ".", "-name", "x.yaml", "-exec", "kubectl", "get", "pods", ";", ...extra] });
    assert.equal(floor.hardReadOnly, false, extra.join(" "));
    assert.equal(floor.floorPercent >= 35, true, extra.join(" "));
  }
});

test("a live command or tool that is asked about has a floor from 25% to 85%", () => {
  const rows = [
    [{ toolName: "edit", input: { path: "a.md" } }, 35, "MEDIUM"],
    [{ toolName: "write", input: { path: "a.md" } }, 35, "MEDIUM"],
    [{ toolName: "my_extension_tool", input: {} }, 35, "MEDIUM"],
    [{}, 35, "MEDIUM"],
    [{ command: "kubectl --context kind-lab -n kafka annotate pod lab-broker-0 a=b" }, 25, "LOW"],
    [{ command: "kubectl -n kafka label pod lab-broker-0 a=b" }, 25, "LOW"],
    [{ command: "kubectl -n kafka scale deployment demo-connect --replicas=3", currentReplicas: 2 }, 25, "LOW"],
    [{ command: "kubectl -n kafka scale deployment demo-connect --replicas=3" }, 45, "MEDIUM"],
    [{ command: "kubectl -n kafka scale deployment demo-connect --replicas 3", currentReplicas: 5 }, 60, "HIGH"],
    [{ command: "kubectl -n kafka rollout restart deployment demo-connect" }, 45, "MEDIUM"],
    [{ command: DELETE_POD }, 45, "MEDIUM"],
    [{ command: "kubectl -n kafka delete pod/lab-broker-0" }, 45, "MEDIUM"],
    [{ command: "kubectl -n kafka delete pods --all" }, 65, "HIGH"],
    [{ command: "kubectl -n kafka delete pod a b" }, 65, "HIGH"],
    [{ command: "kubectl -n kafka scale deployment demo-connect --replicas=0" }, 65, "HIGH"],
    [{ command: "helm upgrade demo ./chart" }, 65, "HIGH"],
    [{ command: "helm rollback demo 3" }, 65, "HIGH"],
    [{ command: "kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type topics --entity-name orders --add-config retention.ms=1000" }, 65, "HIGH"],
    [{ command: "kubectl -n kafka apply -f topic.yaml" }, 65, "HIGH"],
    [{ command: "kubectl -n kafka patch deployment demo-connect --type merge -p {}" }, 65, "HIGH"],
    [{ toolName: "mcp__schema_registry__register_schema", input: {} }, 45, "MEDIUM"],
    [{ toolName: "mcp__schema_registry__delete_subject", input: {} }, 65, "HIGH"],
    [{ command: "kubectl delete kafka demo" }, 85, "CRITICAL"],
    [{ command: DELETE_TOPIC }, 85, "CRITICAL"],
    [{ command: "kubectl -n kafka delete kafkatopic.kafka.strimzi.io/orders" }, 85, "CRITICAL"],
    [{ command: "kubectl -n kafka delete kafkaconnect demo" }, 85, "CRITICAL"],
    [{ command: "kubectl -n kafka delete kafkaconnector sink" }, 85, "CRITICAL"],
    [{ command: "kubectl -n kafka delete statefulset demo-kafka" }, 85, "CRITICAL"],
    [{ command: "kubectl -n kafka delete pvc data-demo-kafka-0" }, 85, "CRITICAL"],
    [{ command: "kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic orders" }, 85, "CRITICAL"],
    [{ command: "helm uninstall demo" }, 85, "CRITICAL"],
  ];
  for (const [option, percent, band] of rows) {
    const floor = deterministicRiskFloor({ decisionAction: "ask", ...option });
    assert.deepEqual([floor.floorPercent, floor.band, floor.hardReadOnly, floor.hardBlocked], [percent, band, false, false], JSON.stringify(option));
    assert.equal(typeof floor.driver === "string" && floor.driver.length > 10, true);
  }
  // The namespace is a flag value, never the resource: a pod in namespace kafka is still one pod.
  assert.equal(deterministicRiskFloor({ command: "kubectl delete pod lab-broker-0 -n kafka" }).floorPercent, 45);
});

test("a GitOps proposal starts at 20% and rises with the hazards in the manifest", () => {
  const withConfig = (line, partitions = 3) => topic(partitions).replace('    retention.ms: "86400000"\n', `    retention.ms: "86400000"\n${line}`);
  const kafka = (replicas, extra = "") => `apiVersion: kafka.strimzi.io/v1\nkind: Kafka\nmetadata:\n  name: demo\nspec:\n  kafka:\n    replicas: ${replicas}\n    storage:\n      type: persistent-claim\n      size: 100Gi\n${extra}`;
  const base20 = deterministicRiskFloor({ kind: "gitops-proposal" });
  assert.deepEqual([base20.floorPercent, base20.band, base20.driver], [20, "LOW", "GitOps patch goes through review before apply."]);
  const rows = [
    ["an Argo CD application", { manifest: "apiVersion: argoproj.io/v1alpha1\nkind: Application\nmetadata:\n  name: demo\n" }, 20, "LOW"],
    ["a topic that did not change", { manifest: topic(3), base: topic(3) }, 25, "LOW"],
    ["more partitions", { manifest: topic(6), base: topic(3) }, 25, "LOW"],
    ["a retention change", { manifest: topic(3).replace("86400000", "3600000"), base: topic(3) }, 30, "MEDIUM"],
    ["a memory bump", { manifest: kafka(3, "    resources:\n      requests:\n        memory: 8Gi\n"), base: kafka(3, "    resources:\n      requests:\n        memory: 4Gi\n") }, 35, "MEDIUM"],
    ["a Kafka cluster edit", { manifest: kafka(3), base: kafka(3) }, 35, "MEDIUM"],
    ["min.insync.replicas lowered", { manifest: withConfig('    min.insync.replicas: "1"\n'), base: withConfig('    min.insync.replicas: "2"\n') }, 60, "HIGH"],
    ["min.insync.replicas set to 1 with no base", { manifest: withConfig("    min.insync.replicas: 1\n") }, 60, "HIGH"],
    ["the replication factor of a topic lowered", { manifest: topic(3).replace("replicas: 3", "replicas: 2"), base: topic(3) }, 60, "HIGH"],
    ["brokers scaled down", { manifest: kafka(3), base: kafka(5) }, 60, "HIGH"],
    ["default.replication.factor lowered in a diff", { diff: "--- a/k.yaml\n+++ b/k.yaml\n@@ -1 +1 @@\n-      default.replication.factor: 3\n+      default.replication.factor: 2\n" }, 60, "HIGH"],
    ["replicas set to 0", { manifest: kafka(0), base: kafka(3) }, 80, "HIGH"],
    ["storage shrunk", { manifest: kafka(3).replace("100Gi", "50Gi"), base: kafka(3) }, 80, "HIGH"],
    ["a topic removed from the file", { manifest: topic(3), base: `${topic(3)}---\n${topic(3, { name: "audit" })}` }, 80, "HIGH"],
    ["a delete named in the summary", { manifest: topic(3), summary: "Delete the topic audit, it is unused." }, 80, "HIGH"],
    ["a delete operation", { operation: "delete" }, 80, "HIGH"],
    ["unclean leader election", { manifest: withConfig('    unclean.leader.election.enable: "true"\n'), base: topic(3) }, 90, "CRITICAL"],
    ["unclean leader election with every other hazard", { manifest: withConfig('    unclean.leader.election.enable: true\n    min.insync.replicas: 1\n').replace("replicas: 3", "replicas: 0"), base: topic(3) }, 90, "CRITICAL"],
  ];
  for (const [label, option, percent, band] of rows) {
    const floor = deterministicRiskFloor({ kind: "gitops-proposal", ...option });
    assert.deepEqual([floor.floorPercent, floor.band], [percent, band], label);
    assert.equal(floor.hardReadOnly || floor.hardBlocked, false, label);
  }
  // A value that was already there is not a change: only what moved counts when there is a base.
  const already = withConfig('    min.insync.replicas: "1"\n');
  assert.equal(deterministicRiskFloor({ kind: "gitops-proposal", manifest: already.replace("partitions: 3", "partitions: 6"), base: already }).floorPercent, 25);
  assert.equal(deterministicRiskFloor({ kind: "gitops-proposal", manifest: withConfig('    unclean.leader.election.enable: "false"\n'), base: topic(3) }).floorPercent, 25);
});

// ---- 2. the evidence ceiling

test("a change is capped by how many required checks were observed: 0 of 3 is 35, 1 of 3 is 57, 3 of 3 is 100", async () => {
  const required = ["ksre:collector/a", "ksre:collector/b", "ksre:collector/c"];
  const option = { decisionAction: "ask", command: DELETE_POD };
  const findings = ["Broker pod lab-broker-0 is NotReady."];
  const expected = [[[], 35], [["ksre:collector/b"], 57], [["ksre:collector/a", "ksre:collector/b"], 78], [required, 100]];
  for (const [observed, ceiling] of expected) {
    const bounds = epistemicSolvesBounds(option, { requiredCollectors: required, observedCollectors: observed, findings });
    assert.equal(bounds.ceilingPercent, ceiling, `${observed.length} of 3`);
    assert.equal(bounds.baselinePercent <= ceiling, true);
    assert.equal(bounds.isDiagnostic, false);
    assert.deepEqual(bounds.required, required);
    assert.deepEqual(bounds.observed, observed);
    const score = await scoreAskOption(option, { requiredCollectors: required, observedCollectors: observed, findings });
    assert.equal(score.solvesPercent <= ceiling, true);
    assert.equal(score.ceilingPercent, ceiling);
  }
  const none = epistemicSolvesBounds(option, { requiredCollectors: required, observedCollectors: [], findings });
  assert.deepEqual([none.baselinePercent, none.band], [35, "UNCERTAIN"]);
  assert.match(none.driver, /^Missing required read-only check\(s\): ksre:collector\/a, ksre:collector\/b, ksre:collector\/c\. /);
  const all = epistemicSolvesBounds(option, { requiredCollectors: required, observedCollectors: required, findings });
  assert.deepEqual([all.baselinePercent, all.band], [70, "LIKELY"]);
  assert.doesNotMatch(all.driver, /Missing/);
  // Repeated ids and ids that are not required do not move the count.
  const repeated = epistemicSolvesBounds(option, { requiredCollectors: [...required, "ksre:collector/a"], observedCollectors: ["ksre:collector/a", "ksre:collector/a", "other"] });
  assert.equal(repeated.ceilingPercent, 57);
  assert.equal(epistemicSolvesBounds(option, {}).ceilingPercent, 50);
  assert.equal(epistemicSolvesBounds(option).ceilingPercent, 50);
});

test("with no required check named a change is held at 50, and the lowest ceiling holds on every backend and fallback", async () => {
  const pod = { decisionAction: "ask", command: DELETE_POD };
  const brokerFinding = "Broker pod lab-broker-0 is NotReady.";
  const LEAD = /^No required read-only check was given; Solves is capped at 50%\. /;

  // Aimed at the finding and naming its resource: the rules would say 55, and the cap holds 50.
  const aligned = epistemicSolvesBounds(pod, { findings: [brokerFinding] });
  assert.deepEqual([aligned.ceilingPercent, aligned.baselinePercent, aligned.band, aligned.mismatch, aligned.isDiagnostic], [50, 50, "PARTIAL", false, false]);
  assert.match(aligned.driver, LEAD);
  assert.match(aligned.driver, /Acts on what the active finding is about \(broker\)\.$/);
  for (const context of [{}, { requiredCollectors: [] }, { requiredCollectors: [], observedCollectors: ["a"] }]) {
    const unknown = epistemicSolvesBounds(pod, context);
    assert.deepEqual([unknown.ceilingPercent, unknown.baselinePercent, unknown.band], [50, 35, "UNCERTAIN"], JSON.stringify(context));
    assert.match(unknown.driver, LEAD);
  }
  // A finding the option cannot be tied to is "unknown" too: 25 under the same 50.
  const untied = epistemicSolvesBounds({ decisionAction: "ask", toolName: "edit", input: { path: "a.md" } }, { findings: [brokerFinding] });
  assert.deepEqual([untied.ceilingPercent, untied.baselinePercent, untied.mismatch], [50, 25, false]);

  // Aimed at another subsystem: the ceiling is 15 and the baseline 10, with or without required checks.
  for (const [context, lead] of [
    [{ findings: [SCHEMA_FINDING] }, /^Acts on broker, while the active finding is about schema-registry\.$/],
    [{ findings: [SCHEMA_FINDING], requiredCollectors: ["a", "b"], observedCollectors: [] }, /^Missing required read-only check\(s\): a, b\. Acts on broker, /],
    [{ findings: [SCHEMA_FINDING], requiredCollectors: ["a", "b"], observedCollectors: ["a"] }, /^Missing required read-only check\(s\): b\. Acts on broker, /],
    [{ findings: [SCHEMA_FINDING], requiredCollectors: ["a", "b"], observedCollectors: ["a", "b"] }, /^Every required read-only check was observed\. Acts on broker, /],
  ]) {
    const mismatch = epistemicSolvesBounds(pod, context);
    assert.deepEqual([mismatch.ceilingPercent, mismatch.baselinePercent, mismatch.band, mismatch.mismatch], [15, 10, "NONE", true], JSON.stringify(context));
    assert.match(mismatch.driver, lead);
    assert.doesNotMatch(mismatch.driver, /capped at 50%/);
  }
  // With every required check observed, a change aimed at the finding is still free to reach 100.
  assert.equal(epistemicSolvesBounds(pod, { findings: [brokerFinding], requiredCollectors: ["a"], observedCollectors: ["a"] }).ceilingPercent, 100);

  // A read and a refused option are what they were.
  const read = epistemicSolvesBounds({ command: "kubectl --context kind-lab -n kafka get pods" }, {});
  assert.deepEqual([read.ceilingPercent, read.baselinePercent, read.band, read.isDiagnostic], [90, 25, INFO_GAIN_BAND, true]);
  const refused = epistemicSolvesBounds({ decisionAction: "deny", command: DELETE_POD }, {});
  assert.deepEqual([refused.ceilingPercent, refused.baselinePercent, refused.band], [0, 0, "NONE"]);

  // Every backend, a backend that lies, one that fails and one that is refused.
  const fence = { id: "DEC-2026-104", environment: "", status: "active", title: "Pods are never deleted by hand", decision: "The operator rolls pods.", because: "A manual delete hid a fault.", alternatives_rejected: ["delete pod"] };
  const backends = [
    ["deterministic", () => ({ backend: "deterministic", env: {} }), false],
    ["local-logprobs, lying", () => ({ backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: logprobStub((question) => (isRiskQuestion(question) ? 0.001 : 0.999)).fetchImpl }), true],
    ["jev, lying", () => ({ backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: jevStub((id) => (riskIds.has(id) ? 0 : 1)).fetchImpl }), true],
    ["local-logprobs, failing", () => ({ backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: async () => { throw new Error("down"); } }), false],
    ["jev, not a number", () => ({ backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: jevStub(() => Number.NaN).fetchImpl }), false],
    ["jev, refused", () => ({ backend: "jev", baseUrl: REMOTE, fetchImpl: async () => { throw new Error("not expected"); } }), false],
    ["a backend that is not one", () => ({ backend: "made-up" }), false],
  ];
  for (const [name, settings, used] of backends) {
    const noEvidence = await scoreAskOption(pod, { findings: [brokerFinding] }, settings());
    assert.equal(noEvidence.backendUsed, used, name);
    assert.deepEqual([noEvidence.ceilingPercent, noEvidence.baselinePercent, noEvidence.solvesPercent, noEvidence.solvesBand], [50, 50, 50, "PARTIAL"], name);
    assert.equal(noEvidence.riskPercent >= 45, true, name);
    assert.match(noEvidence.solvesDriver, LEAD, name);
    if (used) assert.match(noEvidence.solvesDriver, /The model probes said 100%; the evidence cap holds it at 50%\.$/, name);

    const aimedElsewhere = await scoreAskOption(pod, { findings: [SCHEMA_FINDING] }, settings());
    assert.deepEqual([aimedElsewhere.ceilingPercent, aimedElsewhere.baselinePercent, aimedElsewhere.solvesPercent, aimedElsewhere.solvesBand], [15, 10, used ? 15 : 10, "NONE"], name);
    const observed = await scoreAskOption(pod, { findings: [SCHEMA_FINDING], requiredCollectors: ["a"], observedCollectors: ["a"] }, settings());
    assert.deepEqual([observed.ceilingPercent, observed.solvesPercent <= 15, observed.baselinePercent <= observed.ceilingPercent], [15, true, true], name);

    const diagnostic = await scoreAskOption({ command: "kubectl --context kind-lab -n kafka get pods" }, {}, settings());
    assert.deepEqual([diagnostic.riskPercent, diagnostic.riskBand, diagnostic.hardReadOnly, diagnostic.solvesBand, diagnostic.isDiagnostic, diagnostic.ceilingPercent], [0, "NONE", true, INFO_GAIN_BAND, true, 90], name);
    assert.equal(diagnostic.solvesPercent > 0 && diagnostic.solvesPercent <= 90, true, `${name}: a read keeps a number of its own, ${diagnostic.solvesPercent}`);
    assert.equal(diagnostic.baselinePercent, 25, name);

    const denied = await scoreAskOption({ decisionAction: "deny", command: DELETE_POD }, { findings: [brokerFinding] }, settings());
    assert.deepEqual([denied.riskPercent, denied.solvesPercent, denied.hardBlocked, denied.ceilingPercent], [100, 0, true, 0], name);

    const fenced = await scoreAskOption(pod, { environment: "lab", findings: [brokerFinding], activeDecisions: [fence] }, settings());
    assert.deepEqual(fenced.decisionIds, ["DEC-2026-104"], name);
    assert.deepEqual([fenced.riskPercent >= 65, fenced.ceilingPercent, fenced.baselinePercent, fenced.solvesPercent <= 15], [true, 15, 15, true], name);
  }
});

test("an option aimed at another subsystem is at most 15%, and one aimed at the finding is 45 to 70", () => {
  const mismatch = epistemicSolvesBounds({ command: DELETE_POD }, { findings: [SCHEMA_FINDING] });
  assert.equal(mismatch.baselinePercent <= 15, true);
  assert.equal(mismatch.band, "NONE");
  assert.match(mismatch.driver, /Acts on broker, while the active finding is about schema-registry\./);
  const tool = epistemicSolvesBounds({ toolName: "mcp__schema_registry__set_compatibility", input: {} }, { findings: [{ line: SCHEMA_FINDING }] });
  assert.deepEqual([tool.baselinePercent, tool.band], [45, "PARTIAL"]);
  const named = epistemicSolvesBounds({ command: DELETE_POD }, { findings: ["lab-broker-0 restarted 14 times"], requiredCollectors: ["a"], observedCollectors: ["a"] });
  assert.equal(named.baselinePercent, 70);
  const proposal = epistemicSolvesBounds({ kind: "gitops-proposal", manifest: topic(6), targets: [{ kind: "KafkaTopic", name: "events" }] }, { rootCauses: ["topic events has too few partitions"] });
  assert.equal(proposal.baselinePercent >= 45 && proposal.baselinePercent <= 70, true);
  const unknown = epistemicSolvesBounds({ command: DELETE_POD }, {});
  assert.deepEqual([unknown.baselinePercent, unknown.band], [35, "UNCERTAIN"]);
  const blocked = epistemicSolvesBounds({ decisionAction: "deny", command: DELETE_POD }, { findings: ["Broker pod lab-broker-0 is NotReady."] });
  assert.deepEqual([blocked.ceilingPercent, blocked.baselinePercent, blocked.band], [0, 0, "NONE"]);
});

test("a read-only option is INFO GAIN at 0% risk, and counts the missing checks it observes", async () => {
  const context = { requiredCollectors: ["a", "b", "c"], observedCollectors: ["c"] };
  const read = { command: "kubectl -n kafka get pods" };
  const rows = [[[], 45], [["a"], 60], [["a", "b"], 75], [["a", "b", "c", "zzz"], 75]];
  for (const [collectors, baseline] of rows) {
    const bounds = epistemicSolvesBounds({ ...read, collectors }, context);
    assert.deepEqual([bounds.baselinePercent, bounds.ceilingPercent, bounds.band, bounds.isDiagnostic], [baseline, 90, INFO_GAIN_BAND, true], collectors.join(","));
  }
  assert.equal(epistemicSolvesBounds({ ...read, collectors: ["a", "b", "c", "d"] }, { requiredCollectors: ["a", "b", "c", "d"], observedCollectors: [] }).baselinePercent, 85, "the gain stops at 85");
  assert.equal(epistemicSolvesBounds(read, { requiredCollectors: ["a"], observedCollectors: ["a"] }).baselinePercent, 25);
  assert.equal(epistemicSolvesBounds(read, {}).baselinePercent, 25);
  assert.match(epistemicSolvesBounds({ ...read, observes: ["a"] }, context).driver, /^Observes 1 of 2 missing required read-only check\(s\): a\./);
  assert.match(epistemicSolvesBounds(read, context).driver, /missing required read-only check\(s\) stay open: a, b\./);

  const score = await scoreAskOption({ ...read, collectors: ["a", "b"] }, context);
  assert.deepEqual([score.riskPercent, score.riskBand, score.hardReadOnly], [0, "NONE", true]);
  assert.deepEqual([score.solvesPercent, score.solvesBand, score.isDiagnostic], [75, "INFO GAIN", true]);
  assert.deepEqual([score.backend, score.backendUsed, score.reason], ["deterministic", false, null]);
});

test("a collector id that is not a plain id is never printed", () => {
  const odd = `a b\n${SECRET_WORD}=${VALUE}`;
  const bounds = epistemicSolvesBounds({ command: DELETE_POD }, { requiredCollectors: [odd, "ok-1"], observedCollectors: [] });
  assert.equal(bounds.driver.includes(VALUE), false);
  assert.match(bounds.driver, /Missing required read-only check\(s\): ok-1 and 1 more\./);
  assert.match(epistemicSolvesBounds({ command: DELETE_POD }, { requiredCollectors: [odd] }).driver, /: 1 unnamed\./);
});

// ---- 3. a model can raise risk and lower solves, and nothing else

test("a backend that claims no risk and a sure fix cannot go under the floor or over the ceiling", async () => {
  const lying = () => logprobStub((question) => (isRiskQuestion(question) ? 0.001 : 0.999));
  const cases = [
    [{ decisionAction: "ask", command: DELETE_TOPIC }, { requiredCollectors: ["a", "b"], observedCollectors: [] }],
    [{ decisionAction: "ask", command: DELETE_POD }, { requiredCollectors: ["a", "b"], observedCollectors: ["a"], findings: ["Broker pod lab-broker-0 is NotReady."] }],
    [{ kind: "gitops-proposal", manifest: topic(3).replace("replicas: 3", "replicas: 1"), base: topic(3) }, { requiredCollectors: ["a", "b", "c"], observedCollectors: [] }],
    [{ decisionAction: "ask", toolName: "edit", input: { path: "a.md" } }, {}],
  ];
  for (const [option, context] of cases) {
    const stub = lying();
    const score = await scoreAskOption(option, context, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: stub.fetchImpl });
    assert.equal(score.backendUsed, true, JSON.stringify(option));
    assert.equal(stub.calls.length, RISK_PROBES.length + SOLVES_PROBES.length);
    assert.equal(score.riskPercent >= score.floorPercent, true);
    assert.equal(score.riskPercent, score.floorPercent, "a model that says no risk leaves the floor where it is");
    assert.equal(score.solvesPercent <= score.ceilingPercent, true);
    assert.equal(score.solvesPercent, score.ceilingPercent, "a model that says 99.9% is cut to the ceiling");
  }
  const topicDelete = await scoreAskOption(cases[0][0], cases[0][1], { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: lying().fetchImpl });
  assert.deepEqual([topicDelete.riskPercent, topicDelete.riskBand, topicDelete.solvesPercent, topicDelete.solvesBand], [85, "CRITICAL", 35, "UNCERTAIN"]);
  assert.match(topicDelete.solvesDriver, /The model probes said 100%; the evidence cap holds it at 35%\./);

  // The same holds for every pair of answers a backend could give.
  for (const pRisk of [0, 0.25, 0.5, 0.75, 1]) {
    for (const pSolves of [0, 0.25, 0.5, 0.75, 1]) {
      const stub = jevStub((id) => (riskIds.has(id) ? pRisk : pSolves));
      const score = await scoreAskOption(cases[1][0], cases[1][1], { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: stub.fetchImpl });
      assert.equal(score.backendUsed, true);
      assert.equal(score.riskPercent >= 45 && score.riskPercent <= 100, true, `${pRisk} ${pSolves}`);
      assert.equal(score.solvesPercent >= 0 && score.solvesPercent <= 68, true, `${pRisk} ${pSolves}`);
      assert.equal(score.riskPercent, Math.max(45, Math.round(100 * pRisk)));
      assert.equal(score.solvesPercent, Math.min(68, Math.round(100 * pSolves)));
    }
  }
});

test("a backend can raise risk and lower solves, and its numbers that are not numbers are thrown away", async () => {
  const careful = logprobStub((question) => (isRiskQuestion(question) ? 0.9 : 0.1));
  const annotate = { decisionAction: "ask", command: "kubectl -n kafka annotate pod lab-broker-0 a=b" };
  const score = await scoreAskOption(annotate, {}, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: careful.fetchImpl });
  assert.deepEqual([score.floorPercent, score.riskPercent, score.riskBand], [25, 90, "CRITICAL"]);
  assert.match(score.riskDriver, /The model probes raised it above the rule floor of 25%\./);
  assert.deepEqual([score.ceilingPercent, score.solvesPercent, score.solvesBand], [50, 10, "NONE"]);

  for (const bad of [Number.NaN, 2, -1, "0.5", null]) {
    const stub = jevStub(() => bad);
    const fallback = await scoreAskOption({ decisionAction: "ask", command: DELETE_TOPIC }, { requiredCollectors: ["a"], observedCollectors: [] }, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: stub.fetchImpl });
    assert.equal(fallback.backendUsed, false, String(bad));
    assert.deepEqual([fallback.riskPercent, fallback.solvesPercent <= 35], [85, true], String(bad));
  }
});

test("a refused option and a read keep their fixed numbers with any backend", async () => {
  const stub = logprobStub((question) => (isRiskQuestion(question) ? 0.999 : 0.999));
  const settings = { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: stub.fetchImpl };
  const denied = await scoreAskOption({ decisionAction: "deny", command: DELETE_TOPIC }, {}, settings);
  assert.deepEqual([denied.riskPercent, denied.riskBand, denied.solvesPercent, denied.solvesBand, denied.backendUsed, denied.reason], [100, "CRITICAL", 0, "NONE", false, "not-asked-blocked"]);
  assert.equal(stub.calls.length, 0, "a refused option asks no model");
  const read = await scoreAskOption({ command: "kubectl -n kafka get pods" }, { requiredCollectors: ["a"], observedCollectors: [] }, settings);
  assert.deepEqual([read.riskPercent, read.riskBand, read.solvesBand, read.backendUsed], [0, "NONE", "INFO GAIN", true]);
  assert.equal(read.solvesPercent, 90, "a read is cut to the diagnostic ceiling");
  assert.equal(stub.calls.length, SOLVES_PROBES.length, "a read is not asked how risky it is");
});

// ---- 4. the local-logprobs backend

test("yesProbability is the softmax of the Yes and No variants in top_logprobs", () => {
  const top = (entries) => ({ choices: [{ logprobs: { content: [{ top_logprobs: entries.map(([token, p]) => ({ token, logprob: Math.log(p) })) }] } }] });
  assert.equal(Math.abs(yesProbability(top([["Yes", 0.6], [" yes", 0.2], ["No", 0.15], ["NO", 0.05], ["Maybe", 0.3]])) - 0.8) < 1e-9, true);
  assert.equal(yesProbability(top([["Yes", 0.5]])), 1);
  assert.equal(yesProbability(top([[" no", 0.5]])), 0);
  assert.equal(Math.abs(yesProbability(top([["▁Yes", 0.3], ["ĠNo", 0.1]])) - 0.75) < 1e-9, true);
  for (const body of [null, {}, { choices: [] }, { choices: [{}] }, { choices: [{ logprobs: null }] }, top([["Maybe", 0.9]]), top([]),
    { choices: [{ logprobs: { content: [{ top_logprobs: [{ token: "Yes", logprob: "0" }, { token: "No", logprob: Number.NaN }] }] } }] }]) {
    assert.equal(yesProbability(body), null);
  }
});

test("local-logprobs asks one Yes or No question per probe, with no prose, and folds the answers in", async () => {
  const stub = logprobStub((question) => (isRiskQuestion(question) ? 0.8 : 0.6));
  const score = await scoreAskOption(
    { decisionAction: "ask", command: "kubectl -n kafka annotate pod lab-broker-0 a=b" },
    {},
    { backend: "local-logprobs", baseUrl: "http://127.0.0.1:9/v1/", model: "probe-model", fetchImpl: stub.fetchImpl, timeoutMs: 500 },
  );
  assert.equal(stub.calls.length, 7);
  for (const call of stub.calls) {
    assert.equal(call.url, "http://127.0.0.1:9/v1/chat/completions");
    const { messages, ...rest } = call.body;
    assert.deepEqual(rest, { model: "probe-model", temperature: 0, max_tokens: 1, logprobs: true, top_logprobs: 5 });
    assert.deepEqual(messages.map((message) => message.role), ["system", "user"]);
    assert.match(messages[1].content, /Question: .+\?\nAnswer Yes or No\.$/);
    assert.equal(call.signal instanceof AbortSignal, true);
    assert.equal(Object.hasOwn(call.headers, "authorization"), false, "no key was given, so none is sent");
  }
  assert.deepEqual(stub.calls.map((call) => call.body.messages[1].content.split("Question: ")[1].split("\n")[0]), [...RISK_PROBES, ...SOLVES_PROBES].map((probe) => probe.question));
  // The highest weighted risk probe is data_loss at weight 1: 0.8 is 80%. The solves probes average 0.6.
  assert.deepEqual([score.backend, score.backendUsed, score.reason], ["local-logprobs", true, null]);
  assert.deepEqual([score.riskPercent, score.riskBand, score.solvesPercent, score.solvesBand], [80, "HIGH", 50, "PARTIAL"]);
  assert.equal(Math.abs(score.probes.risk.data_loss - 0.8) < 1e-9, true);
  assert.deepEqual(Object.keys(score.probes.solves), SOLVES_PROBES.map((probe) => probe.id));
});

test("local-logprobs works against a real server on 127.0.0.1", async () => {
  const seen = [];
  const server = createServer((request, response) => {
    let text = "";
    request.on("data", (chunk) => { text += chunk; });
    request.on("end", () => {
      seen.push({ url: request.url, body: JSON.parse(text) });
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify(logprobBody(0.5)));
    });
  });
  await new Promise((resolve) => { server.listen(0, "127.0.0.1", resolve); });
  try {
    const baseUrl = `http://127.0.0.1:${server.address().port}/v1`;
    const score = await scoreAskOption({ decisionAction: "ask", command: DELETE_POD }, {}, { backend: "local-logprobs", baseUrl, model: "m" });
    assert.equal(score.backendUsed, true);
    assert.equal(seen.length, 7);
    assert.equal(seen.every((call) => call.url === "/v1/chat/completions" && call.body.max_tokens === 1), true);
    assert.deepEqual([score.riskPercent, score.solvesPercent], [50, 50]);
  } finally {
    await new Promise((resolve) => { server.close(resolve); });
  }
});

test("local-logprobs falls back to the rules when the endpoint is not loopback, fails, is slow, or sends no logprobs", async () => {
  const option = { decisionAction: "ask", command: DELETE_POD };
  const plain = await scoreAskOption(option);
  const same = (score, reason, label) => {
    assert.deepEqual([score.backendUsed, score.reason], [false, reason], label);
    assert.deepEqual([score.riskPercent, score.riskBand, score.solvesPercent, score.solvesBand], [plain.riskPercent, plain.riskBand, plain.solvesPercent, plain.solvesBand], label);
    assert.equal(score.probes, null);
  };
  const unused = logprobStub(() => 0.5);
  for (const baseUrl of ["http://192.0.2.10:8080/v1", "https://models.example.com/v1", "http://127.0.0.1.example.com/v1"]) {
    same(await scoreAskOption(option, {}, { backend: "local-logprobs", baseUrl, fetchImpl: unused.fetchImpl }), "non-loopback-refused", baseUrl);
  }
  same(await scoreAskOption(option, {}, { backend: "local-logprobs", baseUrl: "http://192.0.2.10:8080/v1", allowRemote: true, private: true, fetchImpl: unused.fetchImpl }), "refused-private", "private and remote");
  same(await scoreAskOption(option, { private: true }, { backend: "local-logprobs", baseUrl: "https://models.example.com/v1", allowRemote: true, fetchImpl: unused.fetchImpl }), "refused-private", "private context");
  for (const baseUrl of [undefined, "", "not a url", "ftp://127.0.0.1/v1", 42]) {
    same(await scoreAskOption(option, {}, { backend: "local-logprobs", baseUrl, fetchImpl: unused.fetchImpl }), "no-base-url", String(baseUrl));
  }
  same(await scoreAskOption(option, {}, { backend: "something-else", baseUrl: LOCAL, fetchImpl: unused.fetchImpl }), "unknown-backend", "unknown backend");
  assert.equal(unused.calls.length, 0, "a refused endpoint is never called");

  // A remote endpoint is reached only when the caller allows it, and a private session on loopback still runs.
  const allowed = logprobStub(() => 0.5);
  assert.equal((await scoreAskOption(option, {}, { backend: "local-logprobs", baseUrl: "https://models.example.com/v1", allowRemote: true, fetchImpl: allowed.fetchImpl })).backendUsed, true);
  assert.equal((await scoreAskOption(option, { private: true }, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: allowed.fetchImpl })).backendUsed, true);

  const local = (fetchImpl, extra = {}) => scoreAskOption(option, {}, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl, ...extra });
  same(await local(logprobStub(() => ({ choices: [{ message: { content: "Yes" } }] })).fetchImpl), "missing-logprobs", "no logprobs");
  same(await local(logprobStub(() => ({ choices: [{ logprobs: { content: [{ top_logprobs: [{ token: "Perhaps", logprob: -0.1 }] }] } }] })).fetchImpl), "missing-logprobs", "no Yes or No");
  same(await local(async () => ({ status: 500, json: async () => ({}) })), "backend-http-error", "status 500");
  same(await local(async () => ({ status: 200, text: async () => "not json" })), "backend-error", "bad json");
  same(await local(async () => { throw new Error("connect ECONNREFUSED"); }), "backend-error", "refused");
  same(await local(async () => { throw Object.assign(new Error("slow"), { name: "TimeoutError" }); }), "timeout", "timeout error");
  // A fetch that never answers is stopped by the signal it was given.
  const hanging = (url, init) => new Promise((resolve, reject) => { init.signal.addEventListener("abort", () => reject(init.signal.reason)); });
  same(await local(hanging, { timeoutMs: 20 }), "timeout", "hang");
  // One probe that fails throws the whole answer away, not half of it.
  let count = 0;
  same(await local(async () => { count += 1; return count < 5 ? { status: 200, json: async () => logprobBody(0.99) } : { status: 200, json: async () => ({}) }; }), "missing-logprobs", "the fifth probe fails");
});

test("a backend that answers with a redirect is not followed: nothing reaches the target and the rules decide", async () => {
  const hits = { first: 0, target: 0 };
  const listen = (handler) => new Promise((resolve) => {
    const server = createServer(handler);
    server.listen(0, "127.0.0.1", () => resolve(server));
  });
  const drain = (request, then) => { request.on("data", () => undefined); request.on("end", then); };
  const target = await listen((request, response) => {
    hits.target += 1;
    drain(request, () => {
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify({ ...logprobBody(0.999), scores: Object.fromEntries([...RISK_PROBES, ...SOLVES_PROBES].map((probe) => [probe.id, 0.999])) }));
    });
  });
  const first = await listen((request, response) => {
    hits.first += 1;
    drain(request, () => {
      response.writeHead(307, "Temporary Redirect", { location: `http://127.0.0.1:${target.address().port}${request.url}` });
      response.end();
    });
  });
  try {
    const baseUrl = `http://127.0.0.1:${first.address().port}/v1`;
    const option = { decisionAction: "ask", command: DELETE_POD };
    const context = { requiredCollectors: ["a"], observedCollectors: [] };
    const plain = await scoreAskOption(option, context);
    // With one probe at a time the count of requests is exact. By default up to four probes are
    // out at once, so up to four reach the first listener before the first redirect ends them all.
    // That run is the last one: a request it cancelled may still arrive after the answer.
    for (const [settings, most] of [[{ backend: "local-logprobs", baseUrl, probeConcurrency: 1 }, 1], [{ backend: "jev", allowRemote: true, baseUrl }, 1], [{ backend: "local-logprobs", baseUrl }, 4]]) {
      hits.first = 0;
      const score = await scoreAskOption(option, context, settings);
      assert.deepEqual([score.backend, score.backendUsed, score.reason], [settings.backend, false, "backend-redirect"]);
      assert.equal(score.fallbackReason, "probe-redirect-refused");
      assert.ok(hits.first >= 1 && hits.first <= most, `the first redirect ends the whole answer: ${hits.first} of at most ${most}`);
      assert.equal(hits.target, 0, "nothing was sent to the redirect target");
      assert.deepEqual([score.riskPercent, score.riskBand, score.solvesPercent, score.solvesBand], [plain.riskPercent, plain.riskBand, plain.solvesPercent, plain.solvesBand]);
      assert.equal(score.probes, null);
    }
  } finally {
    await new Promise((resolve) => { first.close(resolve); });
    await new Promise((resolve) => { target.close(resolve); });
  }

  // Every backend request says so, and a fetch that followed one anyway is not believed.
  const seen = [];
  const recording = (answer) => async (url, init) => { seen.push(init.redirect); return answer(init); };
  const option = { decisionAction: "ask", command: DELETE_POD };
  const followed = await scoreAskOption(option, {}, { backend: "local-logprobs", baseUrl: LOCAL, probeConcurrency: 1, fetchImpl: recording(() => ({ status: 200, redirected: true, json: async () => logprobBody(0.5) })) });
  assert.deepEqual([followed.backendUsed, followed.reason], [false, "backend-redirect"]);
  for (const status of [301, 302, 303, 307, 308]) {
    const viaJev = await scoreAskOption(option, {}, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: recording(() => ({ status, json: async () => ({}) })) });
    assert.deepEqual([viaJev.backendUsed, viaJev.reason], [false, "backend-redirect"], String(status));
  }
  const thrown = await scoreAskOption(option, {}, { backend: "local-logprobs", baseUrl: LOCAL, probeConcurrency: 1, fetchImpl: recording(() => { throw Object.assign(new TypeError("fetch failed"), { cause: new Error("unexpected redirect") }); }) });
  assert.deepEqual([thrown.backendUsed, thrown.reason], [false, "backend-redirect"]);
  assert.equal(seen.length, 7);
  assert.equal(seen.every((mode) => mode === "error"), true);
});

// ---- 5. the jev backend

test("jev is refused unless the caller allows a remote call, and always in a private session", async () => {
  const option = { decisionAction: "ask", command: DELETE_POD };
  const stub = jevStub(() => 0.5);
  const jev = (context, extra) => scoreAskOption(option, context, { backend: "jev", baseUrl: REMOTE, fetchImpl: stub.fetchImpl, ...extra });
  const refused = [
    [await jev({}, {}), "remote-not-allowed"],
    [await jev({}, { allowRemote: false }), "remote-not-allowed"],
    [await jev({}, { allowRemote: "true" }), "remote-not-allowed"],
    [await jev({ private: true }, { allowRemote: true }), "refused-private"],
    [await jev({}, { allowRemote: true, private: true }), "refused-private"],
    [await jev({ private: true }, {}), "refused-private"],
    [await jev({}, { allowRemote: true, baseUrl: undefined }), "no-base-url"],
  ];
  for (const [score, reason] of refused) {
    assert.deepEqual([score.backend, score.backendUsed, score.reason], ["jev", false, reason]);
    assert.deepEqual([score.riskPercent, score.riskBand], [45, "MEDIUM"]);
  }
  assert.equal(stub.calls.length, 0, "nothing left the machine");
});

test("jev and local-logprobs send nothing when the option or the context holds a credential", async () => {
  const remote = jevStub(() => 0.5);
  const local = logprobStub(() => 0.5);
  const holders = [
    [{ decisionAction: "ask", command: `kubectl ${TOKEN_FLAG} ${VALUE} -n kafka delete pod x` }, {}],
    [{ decisionAction: "ask", command: DELETE_POD, summary: `${SECRET_WORD}=${VALUE}` }, {}],
    [{ decisionAction: "ask", command: DELETE_POD }, { findings: [`connector failed with ${SECRET_WORD}: ${VALUE}`] }],
    [{ decisionAction: "ask", command: DELETE_POD }, { symptom: `Authorization: Bearer ${VALUE}` }],
    [{ decisionAction: "ask", toolName: "write", input: { path: "a.env", content: `${SECRET_WORD}=${VALUE}\n` } }, {}],
    [{ decisionAction: "ask", toolName: "mcp__schema_registry__register_schema", input: { [SECRET_WORD]: VALUE } }, {}],
    [{ kind: "gitops-proposal", manifest: `${topic(3)}    sasl.jaas.${SECRET_WORD}: ${VALUE}\n` }, {}],
    [{ kind: "gitops-proposal", manifest: topic(3), base: `-----BEGIN ${"PRIVATE"} KEY-----\n${VALUE}\n` }, {}],
    // The kind is sent to a backend, so it is looked at like every other field, and so is the rest.
    [{ decisionAction: "ask", kind: `${SECRET_WORD}=${VALUE}`, command: DELETE_POD }, {}],
    [{ decisionAction: "ask", kind: `Bearer ${VALUE}`, toolName: "edit", input: { path: "a.md" } }, {}],
    [{ decisionAction: "ask", command: DELETE_POD, label: `Restart with ${SECRET_WORD}: ${VALUE}` }, {}],
    [{ decisionAction: "ask", command: DELETE_POD, targets: [{ kind: "Pod", name: `x ${SECRET_WORD}=${VALUE}` }] }, {}],
    [{ decisionAction: "ask", command: DELETE_POD, environment: `lab ${TOKEN_FLAG} ${VALUE}` }, {}],
    [{ decisionAction: "ask", command: DELETE_POD, note: { deep: [`${SECRET_WORD}=${VALUE}`] } }, {}],
    [{ decisionAction: "ask", command: DELETE_POD }, { playbook: { name: `restart ${SECRET_WORD}=${VALUE}` } }],
    [{ decisionAction: "ask", command: DELETE_POD }, { rootCauses: [`${SECRET_WORD}: ${VALUE}`] }],
    [{ decisionAction: "ask", command: DELETE_POD }, { notes: { [SECRET_WORD]: VALUE } }],
  ];
  for (const [option, context] of holders) {
    const viaJev = await scoreAskOption(option, context, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: remote.fetchImpl });
    assert.deepEqual([viaJev.backendUsed, viaJev.reason], [false, "refused-credential"], JSON.stringify(Object.keys(option)));
    const viaLocal = await scoreAskOption(option, context, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: local.fetchImpl });
    assert.deepEqual([viaLocal.backendUsed, viaLocal.reason], [false, "refused-credential"]);
    assert.equal(formatAskOptionScore(viaJev).includes(VALUE), false);
    assert.equal(JSON.stringify(viaJev).includes(VALUE), false);
  }
  assert.equal(remote.calls.length + local.calls.length, 0, "a credential is never sent, not even redacted");
});

test("a top-level sensitive name, a deep flag and a structure too deep to inspect are all refused before a call", async () => {
  const nest = (depth, leaf) => {
    let value = leaf;
    for (let level = 0; level < depth; level += 1) value = level % 2 === 0 ? { next: value } : [value];
    return value;
  };
  const chain = (depth, leaf) => {
    let value = leaf;
    for (let level = 0; level < depth; level += 1) value = { next: value };
    return value;
  };
  const loop = { name: "x" };
  loop.self = loop;
  const wide = Array.from({ length: 2100 }, (_, index) => ({ index }));
  const cases = {
    "short value under a sensitive name on the option": [{ decisionAction: "ask", command: DELETE_POD, [SECRET_WORD]: "short" }, {}],
    "short value under a sensitive name on the context": [{ decisionAction: "ask", command: DELETE_POD }, { [SECRET_WORD]: "short" }],
    "sensitive name nested in the option": [{ decisionAction: "ask", command: DELETE_POD, note: nest(8, { [SECRET_WORD]: "short" }) }, {}],
    "flag-only string at depth 8 of the option": [{ decisionAction: "ask", command: DELETE_POD, note: nest(8, `cmd ${TOKEN_FLAG} short`) }, {}],
    "flag-only string at depth 8 of the context": [{ decisionAction: "ask", command: DELETE_POD }, { notes: nest(8, `cmd ${TOKEN_FLAG} short`) }],
    "flag-only property name": [{ decisionAction: "ask", command: DELETE_POD, note: { [`cmd ${TOKEN_FLAG} short`]: 1 } }, {}],
    "depth 20 with a benign leaf on the option": [{ decisionAction: "ask", command: DELETE_POD, note: chain(20, "ok") }, {}],
    "depth 20 with a benign leaf on the context": [{ decisionAction: "ask", command: DELETE_POD }, { notes: chain(20, "ok") }],
    "more nodes than can be inspected": [{ decisionAction: "ask", command: DELETE_POD, note: wide }, {}],
    "a value that is not plain data": [{ decisionAction: "ask", command: DELETE_POD, note: new Map([["a", "b"]]) }, {}],
    "a structure that holds itself": [{ decisionAction: "ask", command: DELETE_POD, note: loop }, {}],
    "a function":[{ decisionAction: "ask", command: DELETE_POD }, { notes: () => "ok" }],
    "a getter that throws": [{ decisionAction: "ask", command: DELETE_POD, note: { get boom() { throw new Error("no"); } } }, {}],
  };
  const remote = jevStub(() => 0.5);
  const local = logprobStub(() => 0.5);
  for (const [name, [option, context]] of Object.entries(cases)) {
    const viaJev = await scoreAskOption(option, context, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: remote.fetchImpl });
    assert.deepEqual([viaJev.backendUsed, viaJev.reason], [false, "refused-credential"], `jev: ${name}`);
    const viaLocal = await scoreAskOption(option, context, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: local.fetchImpl });
    assert.deepEqual([viaLocal.backendUsed, viaLocal.reason], [false, "refused-credential"], `local-logprobs: ${name}`);
  }
  assert.equal(remote.calls.length + local.calls.length, 0, "nothing uninspected is ever sent");

  // Plain data inside the limits is still asked about: a depth of 12, a wide list, a shared node.
  const shared = { name: "x" };
  const fine = { decisionAction: "ask", command: DELETE_POD, note: chain(12, "ok"), first: shared, second: shared, list:Array.from({ length: 300 }, (_, index) => index) };
  const asked = await scoreAskOption(fine, { notes: [null, 1, true, 2n] }, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: remote.fetchImpl });
  assert.notEqual(asked.reason, "refused-credential");
  assert.equal(asked.backendUsed, true);
  assert.equal(remote.calls.length, 2, "a clean option still reaches the backend");
});

// Both model backends on one option. Gives the two scores and counts every call either made.
function bothBackends() {
  const remote = jevStub(() => 0.5);
  const local = logprobStub(() => 0.5);
  return {
    calls: () => remote.calls.length + local.calls.length,
    remote,
    async score(option, context = {}) {
      return [
        await scoreAskOption(option, context, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: remote.fetchImpl }),
        await scoreAskOption(option, context, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: local.fetchImpl }),
      ];
    },
  };
}

test("a property that is not enumerable, a getter or a setter is refused, and no getter is called", async () => {
  let gets = 0;
  const hidden = (target, name, value) => Object.defineProperty(target, name, { value, enumerable: false });
  const list = ["a", "b"];
  hidden(list, "extra", "ok");
  const sparse = ["a"];
  sparse[3] = "b";
  const getter = { get value() { gets += 1; return "ok"; } };
  const cases = {
    "a hidden summary that holds a credential": [hidden({ decisionAction: "ask", command: DELETE_POD }, "summary", `${SECRET_WORD}=${VALUE}`), {}],
    "a hidden benign property on the option": [hidden({ decisionAction: "ask", command: DELETE_POD }, "summary", "ok"), {}],
    "a hidden benign property on the context": [{ decisionAction: "ask", command: DELETE_POD }, hidden({ findings: [] }, "symptom", "ok")],
    "a hidden benign property in depth": [{ decisionAction: "ask", command: DELETE_POD, note: [{ a: hidden({}, "b", 1) }] }, {}],
    "a hidden property on a list": [{ decisionAction: "ask", command: DELETE_POD, note: list }, {}],
    "a list with a gap": [{ decisionAction: "ask", command: DELETE_POD, note: sparse }, {}],
    "a getter on the option": [Object.defineProperty({ decisionAction: "ask", command: DELETE_POD }, "note", { enumerable: true, get() { gets += 1; return "ok"; } }), {}],
    "a getter in depth": [{ decisionAction: "ask", command: DELETE_POD, note: { deep: [getter] } }, {}],
    "a getter on the context": [{ decisionAction: "ask", command: DELETE_POD }, { notes: getter }],
    "a setter alone": [{ decisionAction: "ask", command: DELETE_POD, note: Object.defineProperty({}, "x", { enumerable: true, set() { gets += 1; } }) }, {}],
  };
  const both = bothBackends();
  for (const [name, [option, context]] of Object.entries(cases)) {
    for (const score of await both.score(option, context)) {
      assert.deepEqual([score.backendUsed, score.reason], [false, "refused-credential"], name);
      assert.equal(JSON.stringify(score).includes(VALUE), false);
    }
  }
  // The rules read the copy too, so a getter on a field they use is not called after the refusal.
  const withGetter = (name, base) => Object.defineProperty(base, name, { enumerable: true, get() { gets += 1; return DELETE_POD; } });
  const findings = { findings: [SCHEMA_FINDING] };
  const onRuleFields = [
    [withGetter("command", { decisionAction: "ask" }), findings],
    [withGetter("summary", { decisionAction: "ask", command: DELETE_POD }), findings],
    [withGetter("toolName", { decisionAction: "ask" }), findings],
    [withGetter("manifest", { kind: "gitops-proposal" }), findings],
    [{ decisionAction: "ask", command: DELETE_POD, targets: [withGetter("name", { kind: "Pod" })] }, findings],
    [{ decisionAction: "ask", command: DELETE_POD }, { findings: [withGetter("line", {})] }],
    // What cannot be read is not taken for a read: the claim stands on a part that is missing.
    [withGetter("command", { decisionAction: "allow", readOnly: true, kind: "diagnostic" }), {}],
  ];
  for (const [option, context] of onRuleFields) {
    for (const score of await both.score(option, context)) {
      assert.deepEqual([score.backendUsed, score.reason, score.hardReadOnly], [false, "refused-credential", false]);
      assert.deepEqual([score.hardBlocked, score.riskPercent, score.solvesPercent], [true, 100, 0], "an option that was not read in full is refused");
    }
  }
  assert.equal(both.calls(), 0, "nothing is sent");
  assert.equal(gets, 0, "no getter and no setter was called");
});

test("what a backend is told comes from the checked copy, so a value that changes on a second read is not sent", async () => {
  // A Proxy answers the check with a clean summary once and with a credential ever after.
  let reads = 0;
  const shifty = new Proxy({ decisionAction: "ask", command: DELETE_POD, summary: "Restart one pod." }, {
    getOwnPropertyDescriptor(target, name) {
      const d = Reflect.getOwnPropertyDescriptor(target, name);
      if (name !== "summary") return d;
      reads += 1;
      return reads === 1 ? d : { ...d, value: `${SECRET_WORD}=${VALUE}` };
    },
    get(target, name) {
      return name === "summary" ? `${SECRET_WORD}=${VALUE}` : target[name];
    },
  });
  const remote = jevStub(() => 0.5);
  const score = await scoreAskOption(shifty, {}, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: remote.fetchImpl });
  assert.equal(score.backendUsed, true);
  assert.equal(remote.calls.length, 2);
  for (const call of remote.calls) {
    assert.match(call.body.subject, /Summary: Restart one pod\./);
    assert.equal(JSON.stringify(call.body).includes(VALUE), false);
  }
  assert.equal(reads, 1, "the summary was read once, by the check");
});

test("a shared structure is read once per object, and the limits stop a large one early", async () => {
  let traps = 0;
  const counted = (target) => new Proxy(target, { ownKeys(inner) { traps += 1; return Reflect.ownKeys(inner); } });

  // 15 objects, 4 ways from each to the next: 4 ** 14 paths, 15 things to read.
  let diamond = counted({ leaf: "ok" });
  for (let level = 0; level < 14; level += 1) diamond = counted({ a: diamond, b: diamond, c: diamond, d: diamond });
  const remote = jevStub(() => 0.5);
  const started = Date.now();
  const wide = await scoreAskOption({ decisionAction: "ask", command: DELETE_POD, note: diamond }, {}, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: remote.fetchImpl });
  assert.deepEqual([wide.backendUsed, wide.reason], [true, null]);
  assert.equal(remote.calls.length, 2);
  assert.equal(traps <= 80, true, `${traps} ownKeys calls for 15 objects`);
  // The same as the arguments of an MCP tool, which the gate's classifier would walk path by path.
  const asInput = await scoreAskOption({ decisionAction: "ask", toolName: "mcp__schema_registry__register_schema", input: diamond }, {}, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: remote.fetchImpl });
  // The copy is clean, so this is the classifier's refusal and not the credential check's.
  assert.deepEqual([asInput.hardBlocked, asInput.riskPercent, asInput.solvesPercent, asInput.backendUsed, asInput.reason], [true, 100, 0, false, "not-asked-blocked"]);
  assert.equal(remote.calls.length, 2, "no call was added");
  assert.equal(Date.now() - started < 2000, true);

  const both = bothBackends();
  const refused = async (name, option, context = {}) => {
    for (const score of await both.score(option, context)) assert.deepEqual([score.backendUsed, score.reason], [false, "refused-credential"], name);
  };

  // A subtree 5 deep fits where it is first met, at depth 2, and not where it is met again, at depth 13.
  const chain = (depth, leaf) => {
    let value = leaf;
    for (let level = 0; level < depth; level += 1) value = { next: value };
    return value;
  };
  const subtree = chain(5, "ok");
  await refused("a shared subtree that is too deep on its second path", { decisionAction: "ask", command: DELETE_POD, near: subtree, far: chain(11, subtree) });
  await refused("the same with the deep path first", { decisionAction: "ask", command: DELETE_POD, far: chain(11, subtree), near: subtree });
  const fits = await scoreAskOption({ decisionAction: "ask", command: DELETE_POD, near: subtree, far: chain(9, subtree) }, {}, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: remote.fetchImpl });
  assert.equal(fits.backendUsed, true, "the same subtree twice, inside the limit both times");

  // 5000 objects in a fan of 70 lists: the node limit stops the walk long before the last one.
  traps = 0;
  const fan = Array.from({ length: 70 }, () => Array.from({ length: 71 }, (_, index) => counted({ index })));
  assert.equal(fan.flat().length >= 4970, true);
  const before = Date.now();
  for (const option of [
    { decisionAction: "ask", command: DELETE_POD, note: fan },
    { decisionAction: "ask", command: DELETE_POD, targets: fan },
    { decisionAction: "ask", toolName: "mcp__schema_registry__register_schema", input: fan },
  ]) {
    traps = 0;
    await refused("more objects than the node limit", option);
    // Two backends, so two walks, each one stopped at the limit.
    assert.equal(traps > 0 && traps <= 2 * 2010, true, `${traps} ownKeys calls over two backends`);
    traps = 0;
    await scoreAskOption(option, {}, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: both.remote.fetchImpl });
    assert.equal(traps <= 2010, true, `${traps} ownKeys calls in one score`);
  }
  // One list of 5000: the step limit stops it before a single member is read.
  traps = 0;
  await refused("more members than the step limit", { decisionAction: "ask", command: DELETE_POD }, { notes: Array.from({ length: 5000 }, (_, index) => counted({ index })) });
  assert.equal(traps, 0);
  assert.equal(Date.now() - before < 2000, true);
  assert.equal(both.calls(), 0, "nothing is sent");
});

test("an MCP tool call whose arguments cannot be classified in full is refused, on every backend, and ranks last", async () => {
  const diamond = () => {
    let value = { leaf: "ok" };
    for (let level = 0; level < 14; level += 1) value = { a: value, b: value, c: value, d: value };
    return value;
  };
  // 22500 objects: more than the classifier is given, and more than the check reads.
  const fan = () => Array.from({ length: 150 }, () => Array.from({ length: 150 }, (_, index) => ({ index })));
  let gets = 0;
  const hidden = (base) => Object.defineProperty(base, "kind", { value: "Secret", enumerable: false });
  const getter = (base) => Object.defineProperty(base, "kind", { enumerable: true, get() { gets += 1; return "ConfigMap"; } });
  // What hides the arguments, beside the ones the policy would refuse on sight.
  const inputs = {
    "a diamond": (base) => ({ ...base, extra: diamond() }),
    "a fan": (base) => ({ ...base, extra: fan() }),
    "a property that is not enumerable": (base) => hidden({ ...base }),
    "a getter": (base) => getter({ name: base.name ?? "x", namespace: "kafka" }),
    "a getter in depth": (base) => ({ ...base, extra: [getter({})] }),
    "a function": (base) => ({ ...base, extra: () => "ok" }),
    "a value that is not plain data": (base) => ({ ...base, extra: new Map([["kind", "Secret"]]) }),
    "a symbol key": (base) => ({ ...base, [Symbol("kind")]: "Secret" }),
    "a list with a property of its own": (base) => ({ ...base, extra: Object.assign(["a"], { kind: "Secret" }) }),
  };
  const tools = [
    ["mcp__kube__get_secret", { name: "x", namespace: "kafka" }],
    ["mcp__kube__get_resource", { kind: "Secret", name: "x", namespace: "kafka" }],
    ["mcp__kube__get_resource", { name: "x", namespace: "kafka" }],
    ["mcp__schema_registry__register_schema", { subject: "orders-value" }],
  ];
  const remote = jevStub(() => 0);
  const local = logprobStub(() => 0.001);
  const backends = [
    { backend: "deterministic" },
    {},
    { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: local.fetchImpl },
    { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: remote.fetchImpl },
  ];
  const started = Date.now();
  for (const [toolName, base] of tools) {
    for (const [name, make] of Object.entries(inputs)) {
      for (const settings of backends) {
        const score = await scoreAskOption({ decisionAction: "ask", toolName, input: make(base) }, {}, settings);
        assert.deepEqual(
          [score.hardBlocked, score.hardReadOnly, score.riskPercent, score.riskBand, score.solvesPercent, score.backendUsed],
          [true, false, 100, "CRITICAL", 0, false],
          `${toolName} with ${name} on ${settings.backend ?? "the default backend"}`,
        );
        assert.equal(score.probes, null);
      }
    }
  }
  // The arguments themselves behind a getter or in a property that is not enumerable, a list
  // that is nearly all gap, and, for the two calls the policy refuses, a fan it can still read.
  const smallFan = () => Array.from({ length: 70 }, () => Array.from({ length: 71 }, (_, index) => ({ index })));
  const more = [];
  for (const [toolName, base] of tools) {
    more.push(["arguments behind a getter", Object.defineProperty({ decisionAction: "ask", toolName }, "input", { enumerable: true, get() { gets += 1; return base; } })]);
    more.push(["arguments in a hidden property", Object.defineProperty({ decisionAction: "ask", toolName }, "input", { enumerable: false, value: base })]);
    more.push(["a list that is nearly all gap", { decisionAction: "ask", toolName, input: { ...base, extra: new Array(50_000_000) } }]);
  }
  for (const [toolName, base] of tools.slice(0, 2)) more.push(["a fan of 5000", { decisionAction: "ask", toolName, input: { ...base, extra: smallFan() } }]);
  for (const [name, option] of more) {
    for (const settings of backends) {
      const score = await scoreAskOption(option, {}, settings);
      assert.deepEqual(
        [score.hardBlocked, score.riskPercent, score.solvesPercent, score.backendUsed],
        [true, 100, 0, false],
        `${option.toolName} with ${name} on ${settings.backend ?? "the default backend"}`,
      );
    }
  }
  assert.equal(remote.calls.length + local.calls.length, 0, "no backend was asked");
  assert.equal(gets, 0, "no getter was called");
  assert.equal(Date.now() - started < 5000, true);

  // The floor alone says the same, with no backend at all.
  for (const make of Object.values(inputs)) {
    const floor = deterministicRiskFloor({ toolName: "mcp__kube__get_resource", input: make({ name: "x" }) });
    assert.deepEqual([floor.floorPercent, floor.hardBlocked, floor.hardReadOnly], [100, true, false]);
  }
  assert.equal(gets, 0);
  // Arguments the classifier can read are still classified as before.
  assert.equal(deterministicRiskFloor({ toolName: "mcp__kube__get_resource", input: { kind: "Secret", name: "x" } }).hardBlocked, true);
  assert.equal(deterministicRiskFloor({ toolName: "mcp__schema_registry__delete_subject", input: { subject: "a", versions: [1, 2] } }).floorPercent, 65);

  // In a menu the refused calls come after everything that can run.
  const options = [
    { label: "Secret tool, diamond", decisionAction: "ask", toolName: "mcp__kube__get_secret", input: inputs["a diamond"]({ name: "x" }) },
    { label: "Delete the topic", decisionAction: "ask", command: DELETE_TOPIC },
    { label: "Resource tool, fan", decisionAction: "ask", toolName: "mcp__kube__get_resource", input: inputs["a fan"]({ kind: "Secret", name: "x" }) },
    { label: "Restart the broker pod", decisionAction: "ask", command: DELETE_POD },
    { label: "Resource tool, hidden kind", decisionAction: "ask", toolName: "mcp__kube__get_resource", input: inputs["a property that is not enumerable"]({ name: "x" }) },
    { label: "Read the pod events", command: "kubectl -n kafka get events" },
  ];
  for (const settings of backends) {
    const ranked = await scoreAskOptions(options, {}, settings);
    assert.deepEqual(ranked.slice(0, 3).map((entry) => entry.label).sort(), ["Delete the topic", "Read the pod events", "Restart the broker pod"]);
    assert.deepEqual(ranked.slice(3).map((entry) => [entry.score.hardBlocked, entry.score.riskPercent, entry.score.solvesPercent]), [[true, 100, 0], [true, 100, 0], [true, 100, 0]]);
    assert.equal(ranked.slice(0, 3).every((entry) => entry.score.hardBlocked === false), true);
  }
});

test("a Kubernetes Secret with data is refused at any depth, and one with none is not", async () => {
  const both = bothBackends();
  const holders = [
    { kind: "Secret", data: { k: "v" } },
    { kind: "v1/Secret", stringData: { k: "v" } },
    { kind: "secrets", data: ["v"] },
    { kind: "Secret", data: 1 },
    // As in src/verifier.mjs: a Secret that names no data at all is not known to be empty.
    { kind: "Secret" },
  ];
  for (const holder of holders) {
    for (const [option, context] of [
      [{ decisionAction: "ask", command: DELETE_POD, note: holder }, {}],
      [{ decisionAction: "ask", command: DELETE_POD, note: [[{ deep: holder }]] }, {}],
      [{ decisionAction: "ask", command: DELETE_POD }, { notes: [holder] }],
    ]) {
      for (const score of await both.score(option, context)) assert.deepEqual([score.backendUsed, score.reason], [false, "refused-credential"], JSON.stringify(holder));
    }
  }
  assert.equal(both.calls(), 0);

  for (const empty of [{ kind: "Secret", data: {} }, { kind: "Secret", data: [] }, { kind: "Secret", data: null, stringData: "" }, { kind: "ConfigMap", data: { k: "v" } }]) {
    const [viaJev] = await both.score({ decisionAction: "ask", command: DELETE_POD, note: empty });
    assert.deepEqual([viaJev.backendUsed, viaJev.reason], [true, null], JSON.stringify(empty));
  }
});

test("jev scores a clean option that is not private, and what it is sent is scrubbed and holds no manifest text", async () => {
  const stub = jevStub((id) => ({ data_loss: 0.2, irreversible: 0.3, availability: 0.9, roll: 1, targets_cause: 0.9, evidence_supports: 0.6, sufficient: 0.3 })[id]);
  const manifest = topic(6, { note: "UNIQUE-MANIFEST-7731" });
  const score = await scoreAskOption(
    { kind: "gitops-proposal", manifest, base: topic(3), summary: "More partitions for the events topic.", targets: [{ kind: "KafkaTopic", name: "events", namespace: "kafka" }] },
    { findings: ["Topic events: consumer lag grows on 3 partitions."], requiredCollectors: ["a", "b"], observedCollectors: ["a", "b"] },
    { backend: "jev", allowRemote: true, baseUrl: `${REMOTE}/`, model: "noul-1", fetchImpl: stub.fetchImpl },
  );
  assert.equal(stub.calls.length, 2, "one call for the risk probes and one for the solves probes");
  assert.equal(stub.calls.every((call) => call.url === `${REMOTE}/noul/probes`), true);
  assert.deepEqual(stub.calls.map((call) => call.body.probes.map((probe) => probe.id)), [RISK_PROBES.map((probe) => probe.id), SOLVES_PROBES.map((probe) => probe.id)]);
  for (const call of stub.calls) {
    assert.equal(call.body.model, "noul-1");
    assert.equal(call.body.subject, scrubText(call.body.subject));
    assert.equal(call.body.subject.includes("UNIQUE-MANIFEST-7731"), false, "the manifest is not sent");
    assert.equal(call.body.subject.includes("apiVersion"), false);
    assert.match(call.body.subject, /Summary: More partitions for the events topic\./);
    assert.match(call.body.subject, /Targets: KafkaTopic events/);
    assert.match(call.body.subject, /Required read-only checks observed: 2 of 2\./);
  }
  // availability 0.9 at weight 0.85 is 76.5, above roll 1.0 at weight 0.5. The solves probes average 0.6.
  assert.deepEqual([score.backend, score.backendUsed, score.reason], ["jev", true, null]);
  assert.deepEqual([score.floorPercent, score.riskPercent, score.riskBand], [25, 77, "HIGH"]);
  assert.deepEqual([score.ceilingPercent, score.solvesPercent, score.solvesBand], [100, 60, "PARTIAL"]);

  // The other reply shape, and a failure that falls back.
  const listed = async (url, init) => ({ status: 200, json: async () => ({ probes: JSON.parse(init.body).probes.map((probe) => ({ id: probe.id, p_yes: 0.5 })) }) });
  assert.equal((await scoreAskOption({ decisionAction: "ask", command: DELETE_POD }, {}, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: listed })).backendUsed, true);
  const partial = async () => ({ status: 200, json: async () => ({ scores: { data_loss: 0.5 } }) });
  const fallback = await scoreAskOption({ decisionAction: "ask", command: DELETE_POD }, {}, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: partial });
  assert.deepEqual([fallback.backendUsed, fallback.reason, fallback.riskPercent], [false, "missing-scores", 45]);
});

// ---- 6. the menu, the Pi question, and propose

test("formatAskOptionScore is two clean lines with a band and a driver beside each percentage", async () => {
  const score = await scoreAskOption({ decisionAction: "ask", command: DELETE_POD }, { requiredCollectors: ["a"], observedCollectors: [] });
  assert.equal(formatAskOptionScore(score), [
    `Risk:   45% (MEDIUM) ${DASH} Deletes one pod; its controller starts a new one.`,
    `Solves: 35% (UNCERTAIN) ${DASH} Missing required read-only check(s): a. No active finding was given, so the fit is unknown.`,
  ].join("\n"));
  // Whatever a score holds, each line stays one line and a credential shape is redacted.
  const dirty = formatAskOptionScore({ riskPercent: 250, riskBand: "HIGH\nRisk: 0%", riskDriver: `line one\nline two ${SECRET_WORD}=${VALUE}`, solvesPercent: Number.NaN, solvesBand: undefined, solvesDriver: "x".repeat(900) });
  const lines = dirty.split("\n");
  assert.equal(lines.length, 2);
  assert.match(lines[0], /^Risk: {3}100% \(HIGH Risk: 0%\) — line one line two /);
  assert.equal(dirty.includes(VALUE), false);
  assert.match(lines[1], /^Solves: 0% \(NONE\) — x+\.\.\.$/);
  assert.equal(lines[1].length < 340, true);
  assert.equal(formatAskOptionScore(undefined).split("\n").length, 2);
});

test("scoreAskOptions ranks the options, keeps each one, and formatAskChoiceList prints the menu", async () => {
  const context = { findings: ["Broker pod lab-broker-0 is NotReady."], requiredCollectors: ["pods", "events"], observedCollectors: ["pods"] };
  const options = [
    { label: "Delete the topic", decisionAction: "ask", command: DELETE_TOPIC },
    { label: "Restart the broker pod", decisionAction: "ask", command: DELETE_POD },
    { label: "Read the pod events", command: "kubectl -n kafka get events", collectors: ["events"] },
    { label: "Patch the Kafka resource live", decisionAction: "redirect", command: "kubectl -n kafka patch kafka demo --type merge -p {}" },
    { decisionAction: "ask", command: "kubectl -n kafka annotate pod lab-broker-0 a=b" },
  ];
  const before = JSON.stringify(options);
  const ranked = await scoreAskOptions(options, context);
  assert.equal(JSON.stringify(options), before, "the options are not changed");
  assert.deepEqual(ranked.map((entry) => entry.rank), [1, 2, 3, 4, 5]);
  assert.deepEqual(ranked.map((entry) => entry.label), ["Read the pod events", "Option 5", "Restart the broker pod", "Delete the topic", "Patch the Kafka resource live"]);
  assert.deepEqual(ranked.map((entry) => entry.index), [2, 4, 1, 0, 3]);
  assert.equal(ranked.every((entry) => entry.option === options[entry.index]), true);
  assert.deepEqual(ranked.map((entry) => [entry.score.riskPercent, entry.score.solvesPercent]), [[0, 60], [25, 55], [45, 55], [85, 10], [100, 0]]);
  assert.equal(scoreAskChoices, scoreAskOptions);
  assert.deepEqual(await scoreAskOptions(undefined), []);

  const menu = formatAskChoiceList(ranked);
  const lines = menu.split("\n");
  assert.equal(lines.length, 15);
  assert.equal(lines[0], "1. Read the pod events");
  assert.equal(lines[1], `   Risk:   0% (NONE) ${DASH} Read-only inspection; no cluster or config mutation.`);
  assert.match(lines[2], /^ {3}Solves: 60% \(INFO GAIN\) — Observes 1 of 1 missing required read-only check\(s\): events\./);
  assert.equal(lines[12], "5. Patch the Kafka resource live");
  assert.match(lines[13], /^ {3}Risk: {3}100% \(CRITICAL\) — /);
  assert.match(lines[14], /^ {3}Solves: 0% \(NONE\) — /);
  for (let i = 0; i < lines.length; i += 3) assert.match(lines[i], /^\d\. \S/);
  assert.equal(formatAskChoiceList([]), "");
  assert.equal(formatAskChoiceList([{ label: `a\nb ${SECRET_WORD}=${VALUE}`, score: ranked[0].score }]).includes(VALUE), false);
});

test("the Pi write gate adds the two lines to the question it asks, and to nothing else", async () => {
  assert.equal(gateScoreOptions, scoreAskOptions);
  assert.equal(gateScoreChoices, scoreAskOptions);
  assert.equal(gateChoiceList, formatAskChoiceList);

  const saved = process.env.KAFKA_SRE_CONFIG;
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-scorer-"));
  const file = path.join(dir, "clusters.json");
  await writeFile(file, JSON.stringify({ environments: [
    { name: "lab", trust: "allow-all", kubeContext: "kind-lab", namespace: "kafka", mcp: ["schema-registry-lab"], ownership: { verifiedAt: "2026-12-01", gitopsManaged: false } },
    { name: "prod", trust: "read-only", kubeContext: "prod", namespace: "kafka", ownership: { verifiedAt: "2026-12-01", gitopsManaged: false } },
  ] }), "utf8");
  process.env.KAFKA_SRE_CONFIG = file;
  const load = (options = {}) => {
    const handlers = {};
    writeGate({ on(name, fn) { handlers[name] = fn; } }, {
      now: new Date("2026-12-02T00:00:00Z"),
      memoryDir: path.join(dir, "memory"),
      auditDir: path.join(dir, "audit"),
      verifyExecution: async () => ({ checked: false, execute: true }),
      ...options,
    });
    return handlers;
  };
  const asked = [];
  const confirm = (answer) => ({ hasUI: true, ui: { confirm: async (title, text) => { asked.push([title, text]); return answer; } } });
  const bash = (command) => ({ toolName: "bash", input: { command } });

  try {
    const handlers = load();
    assert.equal(await handlers.tool_call(bash(DELETE_POD), confirm(true)), undefined);
    assert.equal(asked.length, 1);
    assert.match(asked[0][1], /^Environment lab trust is allow-all\. A destructive call needs the operator's approval for each call even under allow-all\. /);
    assert.equal(asked[0][1].endsWith([
      "",
      "",
      `Risk:   45% (MEDIUM) ${DASH} Deletes one pod; its controller starts a new one.`,
      `Solves: 35% (UNCERTAIN) ${DASH} No required read-only check was given; Solves is capped at 50%. No active finding was given, so the fit is unknown.`,
    ].join("\n")), true);

    // The answer still decides, and a refusal or a call with no UI never carries the lines.
    const declined = await handlers.tool_call(bash(DELETE_TOPIC), confirm(false));
    assert.equal(declined.block, true);
    assert.match(declined.reason, /Blocked by the operator/);
    assert.match(asked[1][1], /\n\nRisk: {3}85% \(CRITICAL\) — Deletes a Kafka, Strimzi or stateful resource\.\nSolves: /);
    const noUi = await handlers.tool_call(bash(DELETE_POD), { hasUI: false });
    assert.equal(noUi.block, true);
    assert.doesNotMatch(noUi.reason, /Risk:|Solves:/);
    const denied = await handlers.tool_call(bash("kubectl --context prod -n kafka delete pod x"), confirm(true));
    assert.doesNotMatch(denied.reason, /Risk:|Solves:/);
    assert.equal(asked.length, 2, "a refusal asks nothing");
    assert.equal(await handlers.tool_call(bash("kubectl --context kind-lab -n kafka get pods"), confirm(false)), undefined);
    assert.equal(asked.length, 2, "a read asks nothing");

    // A file tool, an MCP tool and the operator's own bash get them too.
    assert.equal(await handlers.tool_call({ toolName: "edit", input: { path: "notes.md", edits: [] } }, confirm(true)), undefined);
    assert.match(asked[2][1], /^The edit tool changes a file\. Target path: "notes\.md"\. It runs only when the operator approves it\.\n\nRisk: {3}35% \(MEDIUM\) — Changes a file in the working tree, not the cluster\.\nSolves: /);
    assert.equal(await handlers.tool_call({ toolName: "mcp__schema_registry_lab__delete_subject", input: { subject: "orders-value" } }, confirm(true)), undefined);
    assert.match(asked[3][1], /\n\nRisk: {3}65% \(HIGH\) — /);
    assert.equal((await handlers.user_bash({ command: DELETE_POD }, confirm(false))).result.cancelled, true);
    assert.match(asked[4][1], /\n\nRisk: {3}45% \(MEDIUM\) — /);
    for (const [, text] of asked) assert.equal(text.split("\n\n").length, 2, "one blank line between the reason and the two lines");

    // What the session knows about the incident reaches the scorer.
    asked.length = 0;
    const informed = load({ findings: [SCHEMA_FINDING], requiredCollectors: ["subject-config", "pods"], observedCollectors: [] });
    assert.equal(await informed.tool_call(bash(DELETE_POD), confirm(true)), undefined);
    assert.match(asked[0][1], /\nSolves: 10% \(NONE\) — Missing required read-only check\(s\): subject-config, pods\. Acts on broker, while the active finding is about schema-registry\.$/);

    // A model backend is used only when the session names one. A private session never reaches a remote one.
    asked.length = 0;
    const local = logprobStub((question) => (isRiskQuestion(question) ? 0.95 : 0.999));
    const scored = load({ optionScorer: { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: local.fetchImpl }, requiredCollectors: ["pods"], observedCollectors: [] });
    assert.equal(await scored.tool_call(bash(DELETE_POD), confirm(true)), undefined);
    assert.equal(local.calls.length, 7);
    assert.match(asked[0][1], /\n\nRisk: {3}95% \(CRITICAL\) — .*raised it above the rule floor of 45%\.\nSolves: 35% \(UNCERTAIN\) — .*the evidence cap holds it at 35%\.$/);
    const remote = jevStub(() => 0.5);
    const priv = load({ private: true, optionScorer: { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: remote.fetchImpl } });
    assert.equal(await priv.tool_call(bash(DELETE_POD), confirm(true)), undefined);
    assert.equal(remote.calls.length, 0);
    assert.match(asked[1][1], /\n\nRisk: {3}45% \(MEDIUM\) — /);
    // A backend that throws leaves the question as the rules wrote it.
    const broken = load({ optionScorer: { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: () => { throw new Error("down"); } } });
    assert.equal(await broken.tool_call(bash(DELETE_POD), confirm(true)), undefined);
    assert.match(asked[2][1], /\n\nRisk: {3}45% \(MEDIUM\) — /);
  } finally {
    if (saved === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = saved;
  }
});

test("propose scores a proposal only when asked, and shows the two lines and the JSON field", async () => {
  const ENVS = listEnvironments({ environments: environments() });
  const fixture = await startFixture({ kind: "pass" });
  const verifier = { baseUrl: fixture.url, timeoutMs: 2000 };
  const input = (overrides = {}) => ({ cluster: "demo", proposed: topic(6), base: topic(3), path: PATH_IN_REPO, environments: ENVS, judgeConfig: { enabled: false }, ...overrides });
  const view = (decision) => ({ decision, word: decision.word, reason: decision.reason });
  try {
    // Without the option, the decision, the preview and the JSON are what they were.
    const plain = await decideProposal(input(), { now: NOW, verifier });
    assert.equal(plain.word, "allow");
    assert.equal(Object.hasOwn(plain, "optionScore"), false);
    assert.doesNotMatch(renderPreview(view(plain)), /Risk:|Solves:/);
    assert.equal(Object.hasOwn(renderJson(view(plain)), "optionScore"), false);

    const scored = await decideProposal(input(), { now: NOW, verifier, optionScorer: { backend: "deterministic" } });
    const { optionScore, ...rest } = scored;
    assert.deepEqual(rest, plain, "the score is added and nothing else moves");
    assert.deepEqual([optionScore.riskPercent, optionScore.riskBand, optionScore.floorPercent, optionScore.backendUsed], [25, "LOW", 25, false]);
    const preview = renderPreview(view(scored));
    assert.match(preview, /\nJudge: not enabled\.\nRisk: {3}25% \(LOW\) — Adds partitions to a topic; this cannot be undone\.\nSolves: 35% \(UNCERTAIN\) — No required read-only check was given; Solves is capped at 50%\. No active finding was given, so the fit is unknown\.\n\nManifest \(/);
    assert.equal(preview.replace(/\nRisk: [^\n]*\nSolves: [^\n]*/, ""), renderPreview(view(plain)));
    const json = renderJson(view(scored));
    assert.deepEqual(Object.keys(json), [...Object.keys(renderJson(view(plain))), "optionScore"]);
    assert.deepEqual(json.optionScore, {
      riskPercent: 25,
      riskBand: "LOW",
      riskDriver: "Adds partitions to a topic; this cannot be undone.",
      floorPercent: 25,
      solvesPercent: 35,
      solvesBand: "UNCERTAIN",
      solvesDriver: "No required read-only check was given; Solves is capped at 50%. No active finding was given, so the fit is unknown.",
      ceilingPercent: 50,
      backend: "deterministic",
      backendUsed: false,
      reason: null,
    });
    assert.equal((await decideProposal(input({ includeOptionScore: true }), { now: NOW, verifier })).optionScore.riskPercent, 25);

    // A hazard in the manifest and the evidence of the incident both show.
    const risky = topic(6).replace('    retention.ms: "86400000"\n', '    retention.ms: "86400000"\n    min.insync.replicas: "1"\n');
    const context = { findings: ["Topic events: consumer lag grows on 3 partitions."], requiredCollectors: ["ksre:collector/inspect-isr-status", "ksre:collector/lag"], observedCollectors: ["ksre:collector/lag"] };
    const hazard = await decideProposal(input({ proposed: risky, context }), { now: NOW, verifier, optionScorer: { backend: "deterministic" } });
    assert.equal(hazard.word, "allow", "the score does not change the word");
    assert.deepEqual([hazard.optionScore.riskPercent, hazard.optionScore.riskBand, hazard.optionScore.ceilingPercent], [60, "HIGH", 68]);
    assert.match(renderPreview(view(hazard)), /\nRisk: {3}60% \(HIGH\) — Lowers the replication factor or min\.insync\.replicas, or sets it to 1\.\nSolves: \d+% \([A-Z]+\) — Missing required read-only check\(s\): ksre:collector\/inspect-isr-status\. /);

    // A model backend is bounded here as everywhere, and it is not sent the manifest.
    const lying = jevStub((id) => (riskIds.has(id) ? 0 : 1));
    const bounded = await decideProposal(input({ proposed: risky, context }), { now: NOW, verifier, optionScorer: { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: lying.fetchImpl } });
    assert.deepEqual([bounded.word, bounded.optionScore.backendUsed, bounded.optionScore.riskPercent, bounded.optionScore.solvesPercent], ["allow", true, 60, 68]);
    assert.equal(lying.calls.every((call) => !call.body.subject.includes("apiVersion")), true);

    // A refused proposal is 100 and 0 from its word alone. No backend is asked, and no patch appears.
    const never = jevStub(() => 0.5);
    const remoteScorer = { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: never.fetchImpl };
    const denied = await decideProposal(input({ cluster: "plain" }), { now: NOW, verifier, optionScorer: remoteScorer });
    const secret = await decideProposal(input({ proposed: `${topic(6)}    sasl.jaas.${SECRET_WORD}: ${VALUE}\n` }), { now: NOW, verifier, optionScorer: remoteScorer });
    for (const [decision, word] of [[denied, "deny"], [secret, "block"]]) {
      assert.equal(decision.word, word);
      assert.equal(decision.patch, null);
      assert.deepEqual([decision.optionScore.riskPercent, decision.optionScore.riskBand, decision.optionScore.solvesPercent, decision.optionScore.solvesBand, decision.optionScore.backendUsed], [100, "CRITICAL", 0, "NONE", false]);
      const text = renderPreview(view(decision));
      assert.match(text, /\nRisk: {3}100% \(CRITICAL\) — The gate refuses this option\. It is not offered to run\.\nSolves: 0% \(NONE\) — /);
      assert.match(text, /Patch: none\./);
      assert.equal(text.includes(VALUE) || JSON.stringify(renderJson(view(decision))).includes(VALUE), false);
    }
    assert.equal(never.calls.length, 0);
  } finally {
    await fixture.close();
  }
});
