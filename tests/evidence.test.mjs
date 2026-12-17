import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { loadJson } from "../src/clusters.mjs";
import { readDiagnoseEvidence } from "../src/diagnose.mjs";
import { ONTOLOGY_COLLECTOR_COMMANDS, receiptHash } from "../src/diagnostic-plan.mjs";
import { listEnvironments } from "../src/environments.mjs";
import {
  abstention,
  abstentionLine,
  citedLine,
  citedRecords,
  missingPreconditions,
  planChecks,
  preconditions,
} from "../src/evidence.mjs";
import { buildQuery, collectEvidence, HARNESS_TO_ONTOLOGY_COLLECTORS, resolveObservedCollectors } from "../src/evidence-lookup.mjs";
import { DEFAULT_SYSTEM_PROMPT, EVIDENCE_CONTRACT, TRIAGE_SYSTEM_PROMPT } from "../src/llm.mjs";
import { appendFlag, curateFlags } from "../src/memory.mjs";
import { FRIENDLY_STYLE } from "../src/style.mjs";
import { renderReport } from "../src/report.mjs";
import { evidencePacketLines, triage } from "../src/triage.mjs";
import { reviewVisibleText } from "../src/verifier-proposals.mjs";
import { passEnvelope } from "../src/verifier.mjs";
import { lookupDetails, lookupRecord, planScript, startFixture } from "./verifier-fixture.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const DASH = "—";
const CHECK = "ksre:collector/inspect-isr-status";
const SYMPTOM = "ksre:symptom/under-replicated-partitions";

function overlayRecord(overrides = {}) {
  return lookupRecord({
    id: "overlay:runbooks/isr-shrink.md#1",
    provenance: "org-overlay",
    kind: "runbook",
    component: "kafka",
    version: "4.3.2",
    conditions: ["ISR shrinks on one broker only"],
    required_collectors: [CHECK],
    title: "ISR shrink",
    text: "RUNBOOK-BODY-TEXT kubectl delete pod broker-0",
    source: { path: "runbooks/isr-shrink.md", lines: [36, 43], upstream: [] },
    ...overrides,
  });
}

function lookupEnvelope(records) {
  const body = passEnvelope("lookup_kb");
  body.details = lookupDetails(records);
  return body;
}

function section(markdown, title) {
  const found = new RegExp(`^## ${title}\\n\\n([\\s\\S]*?)(?=\\n## |(?![\\s\\S]))`, "m").exec(markdown);
  return found ? found[1] : null;
}

async function incident(extra = {}) {
  const base = await loadJson(new URL("../incidents/example-lag.json", import.meta.url));
  return { ...base, ...extra };
}

const CONFIG = new URL("../config/clusters.example.json", import.meta.url);

async function runCite(extra, fixture, options = {}) {
  return triage(await incident(extra), {
    config: await loadJson(CONFIG),
    noLlm: true,
    cite: true,
    verifierUrl: fixture.url,
    verifierTimeoutMs: 1000,
    ...options,
  });
}

// ---- pure

test("the abstention sentence is exact and holds the em dash", () => {
  const sentence = abstention("ksre:collector/x");
  assert.equal(sentence, `Insufficient live evidence ${DASH} run ksre:collector/x first`);
  assert.equal(sentence.codePointAt(sentence.indexOf("run") - 2), 0x2014);
  assert.equal(sentence.endsWith("."), false);
  assert.equal(abstentionLine({ check: CHECK, condition: null, from: "plan_diagnostics" }).startsWith(`${sentence.replace("ksre:collector/x", CHECK)}.`), true);
});

test("citedRecords keeps the citable fields, drops text and non-relative sources, and is [] for anything but a pass that cited", () => {
  const good = overlayRecord({ title: "Line one\nline `two` \"quoted\"\u0007" });
  const records = citedRecords(lookupEnvelope([
    good,
    lookupRecord({ id: "frame:abs", source: { path: "/etc/runbook.md", lines: [1, 2], upstream: [] } }),
    lookupRecord({ id: "frame:up", source: { path: "../runbook.md", lines: [1, 2], upstream: [] } }),
    lookupRecord({ id: "frame:url", source: { path: "https://host/x.md", lines: [1, 2], upstream: [] } }),
  ]));
  assert.equal(records.length, 1);
  const [record] = records;
  assert.deepEqual(Object.keys(record).sort(), ["component", "conditions", "id", "kind", "provenance", "requiredCollectors", "source", "title", "version"]);
  assert.equal(JSON.stringify(records).includes("RUNBOOK-BODY-TEXT"), false);
  assert.equal(record.title, "Line one line two 'quoted'");
  assert.deepEqual(record.source, { path: "runbooks/isr-shrink.md", lines: [36, 43] });
  assert.deepEqual(record.requiredCollectors, [CHECK]);

  const nohit = passEnvelope("lookup_kb");
  nohit.result.verdict = "repair";
  nohit.result.deterministic_verdict = "repair";
  nohit.result.claim_status = "unverified";
  nohit.details = lookupDetails([]);
  assert.deepEqual(citedRecords(nohit), []);
  assert.deepEqual(citedRecords(null), []);
  assert.deepEqual(citedRecords({ result: { verdict: "pass", claim_status: "observed" }, details: lookupDetails([good]) }), []);
});

test("planChecks reads the read-only collectors in order and the candidate root causes", () => {
  const plan = passEnvelope("plan_diagnostics");
  plan.details = planScript(["ksre:collector/b", "ksre:collector/a"], ["ksre:state/x"]).details;
  plan.details.plan.collectors.push({ id: "ksre:collector/writes", read_only: false });
  assert.deepEqual(planChecks(plan), { checks: ["ksre:collector/b", "ksre:collector/a"], rootCauses: ["ksre:state/x"] });
  assert.deepEqual(planChecks(passEnvelope("plan_diagnostics")), { checks: [], rootCauses: [] });
  assert.deepEqual(planChecks(null), { checks: [], rootCauses: [] });
  const repaired = { ...plan, result: { ...plan.result, verdict: "repair", claim_status: "unverified" } };
  assert.deepEqual(planChecks(repaired), { checks: [], rootCauses: [] });
});

test("a precondition is met only by a check that ran, and a conditional record with no collector names none", () => {
  const cited = citedRecords(lookupEnvelope([
    overlayRecord(),
    overlayRecord({ id: "overlay:runbooks/slow.md#1", required_collectors: [], conditions: ["Only on KRaft"], source: { path: "runbooks/slow.md", lines: [1, 3], upstream: [] } }),
    overlayRecord({ id: "overlay:runbooks/plain.md#1", required_collectors: [], conditions: [], source: { path: "runbooks/plain.md", lines: [1, 3], upstream: [] } }),
  ]));
  const list = preconditions({ plan: { checks: ["ksre:collector/plan-one"], rootCauses: [] }, cited });
  assert.deepEqual(list, [
    { check: "ksre:collector/plan-one", condition: null, from: "plan_diagnostics" },
    { check: CHECK, condition: "ISR shrinks on one broker only", from: "runbooks/isr-shrink.md" },
    { check: null, condition: "Only on KRaft", from: "runbooks/slow.md" },
  ]);
  assert.equal(missingPreconditions(list, []).length, 3);
  assert.deepEqual(missingPreconditions(list, [CHECK]).map((item) => item.check), ["ksre:collector/plan-one", null]);
  assert.equal(missingPreconditions(list, new Set(["ksre:collector/plan-one", CHECK])).length, 1, "a check of null is never met");
  const line = abstentionLine(list[2]);
  assert.equal(line, `Insufficient live evidence ${DASH} run a read-only check of the condition in runbooks/slow.md first.`);
  assert.equal(line.includes("Only on KRaft"), false);
  assert.equal(/ksre:collector/.test(line), false);
  assert.match(abstentionLine(list[1]), /^Insufficient live evidence — run ksre:collector\/inspect-isr-status first\. The condition is "ISR shrinks on one broker only", from runbooks\/isr-shrink\.md\.$/);
  assert.match(abstentionLine(list[0]), /first\. Named by plan_diagnostics\.$/);
});

test("citedLine puts the source first, quotes the title, and says what is missing", () => {
  const [full] = citedRecords(lookupEnvelope([overlayRecord({ conditions: ["Only on KRaft", "Two brokers"] })]));
  assert.equal(citedLine(full), 'runbooks/isr-shrink.md lines 36-43 (org-overlay, runbook, kafka 4.3.2): "ISR shrink". Applies when: Only on KRaft; Two brokers.');
  const [bare] = citedRecords(lookupEnvelope([overlayRecord({ version: null, component: null, conditions: [] })]));
  assert.equal(citedLine(bare), 'runbooks/isr-shrink.md lines 36-43 (org-overlay, runbook, no version given): "ISR shrink". No conditions given.');
  const [noVersion] = citedRecords(lookupEnvelope([overlayRecord({ version: null })]));
  assert.match(citedLine(noVersion), /\(org-overlay, runbook, kafka, no version given\)/);
  const [noComponent] = citedRecords(lookupEnvelope([overlayRecord({ component: null })]));
  assert.match(citedLine(noComponent), /\(org-overlay, runbook, 4\.3\.2\)/);
});

test("no line this module builds can be read as a command, a config, or a manifest", async () => {
  const nasty = overlayRecord({
    title: "kubectl delete pod broker-0",
    conditions: ["kubectl get pods", "$ helm list", "kafka-topics.sh --list", "`kubectl get x`", "```bash\nkubectl get y\n```"],
    source: { path: "kafka-broker-down.md", lines: [1, 2], upstream: [] },
  });
  const cited = citedRecords(lookupEnvelope([nasty, overlayRecord({ id: "overlay:oc/x.md#1", source: { path: "oc/x.md", lines: [1, 2], upstream: [] } }), overlayRecord({ id: "overlay:k.md#1", source: { path: "kubectl-notes.md", lines: [1, 2], upstream: [] } })]));
  const lines = [
    ...cited.map(citedLine),
    ...preconditions({ plan: { checks: [CHECK], rootCauses: [] }, cited }).map(abstentionLine),
    abstentionLine({ check: null, condition: "kubectl get pods", from: "x.md" }),
  ];
  assert.ok(lines.length >= 6);
  let calls = 0;
  const fetchImpl = async () => { calls += 1; throw new Error("not expected"); };
  for (const line of lines) {
    assert.equal(/^(?:\$\s*)?(?:kubectl|oc|helm|kafka-[a-z0-9-]+)\b/.test(line), false, line);
    assert.equal(line.includes("`"), false, line);
    assert.equal(line.includes("\n"), false, line);
    const reviewed = await reviewVisibleText(`- ${line}`, { fetchImpl, timeoutMs: 1000 });
    assert.deepEqual(reviewed.checks, [], line);
  }
  assert.equal(calls, 0);
});

test("the lookup query is the playbook and the first finding, reduced and cut", () => {
  assert.equal(buildQuery("consumer-lag", ["Pod x is not ready; $(rm -rf) `ls` {a}"]), "consumer lag Pod x is not ready rm -rf ls a");
  assert.equal(buildQuery("strimzi-health", []), "strimzi health");
  assert.equal(buildQuery("p", ["a".repeat(500)]).length, 200);
  assert.equal(buildQuery("", []), "kafka");
});

// ---- collectEvidence and triage with the fixture verifier

test("collectEvidence asks lookup_kb always, and the plan and fact frames only for a valid symptom", async () => {
  const fixture = await startFixture({ kind: "pass", details: lookupDetails([overlayRecord()]) });
  try {
    const plain = await collectEvidence({ playbook: "consumer-lag", findings: ["demo-broker-0 not ready"] }, { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.deepEqual(fixture.requests.map((item) => item.url), ["/v1/lookup-kb"]);
    assert.equal(fixture.requests[0].body.limit, 5);
    assert.equal(plain.asked, true);
    assert.equal(plain.cited.length, 1);
    assert.deepEqual(plain.preconditions.map((item) => item.check), [CHECK]);

    const bad = await collectEvidence({ playbook: "consumer-lag", findings: [], symptom: "kubectl delete pod x" }, { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.equal(fixture.requests.length, 2, "an invalid symptom adds no call");
    assert.deepEqual(bad.gaps, ["The incident symptom was ignored because it is not a ksre:symptom id."]);
    assert.equal(JSON.stringify(bad).includes("kubectl delete"), false);

    await collectEvidence({ playbook: "consumer-lag", findings: [], symptom: SYMPTOM }, { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.deepEqual(fixture.requests.slice(2).map((item) => item.url), ["/v1/lookup-kb", "/v1/plan-diagnostics", "/v1/lookup-fact-frames"]);
    assert.equal(fixture.requests[3].body.symptom, SYMPTOM);
    assert.equal(fixture.requests[4].body.symptom, SYMPTOM);
    assert.equal(fixture.requests[4].body.limit, 10);
  } finally {
    await fixture.close();
  }
});

test("records are deduplicated by id and capped at ten", async () => {
  const many = Array.from({ length: 14 }, (_, index) => overlayRecord({ id: `overlay:runbooks/r${index}.md#1`, source: { path: `runbooks/r${index}.md`, lines: [1, 2], upstream: [] } }));
  const fixture = await startFixture({ kind: "pass", details: lookupDetails([...many, many[0]]) });
  try {
    const found = await collectEvidence({ playbook: "x", findings: [], symptom: SYMPTOM }, { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.equal(found.cited.length, 10);
    assert.equal(new Set(found.cited.map((item) => item.id)).size, 10);
  } finally {
    await fixture.close();
  }
});

test("--cite with a conditional overlay record puts the abstention under Hypothesis and the record under Cited", async () => {
  const fixture = await startFixture({ kind: "pass", details: lookupDetails([overlayRecord()]) });
  try {
    const report = await runCite({}, fixture);
    const cited = section(report.markdown, "Cited");
    const hypothesis = section(report.markdown, "Hypothesis");
    assert.match(hypothesis, new RegExp(`Insufficient live evidence ${DASH} run ${CHECK} first`));
    assert.equal(cited.trim(), '- runbooks/isr-shrink.md lines 36-43 (org-overlay, runbook, kafka 4.3.2): "ISR shrink". Applies when: ISR shrinks on one broker only.');
    assert.equal(report.markdown.includes("RUNBOOK-BODY-TEXT"), false);
    assert.equal(report.evidenceAsked, true);
    assert.equal(report.cited.length, 1);
    assert.equal("text" in report.cited[0], false);
    assert.equal(report.abstentions.length, 1);
    assert.deepEqual(fixture.requests.map((item) => item.url), ["/v1/lookup-kb"]);
    assert.match(report.markdown, /demo-broker-0/);
    assert.equal(report.markdown.includes("SHOULD_NOT_APPEAR"), false);
  } finally {
    await fixture.close();
  }
});

test("a plan_diagnostics collector that did not run produces its abstention line, and the root causes stay unverified", async () => {
  const none = { kind: "nohit" };
  const fixture = await startFixture({ byTool: { lookup_kb: none, lookup_fact_frames: none, plan_diagnostics: planScript(["ksre:collector/check-one", "ksre:collector/check-two"], ["ksre:state/cause-a", "ksre:state/cause-b"]) } });
  try {
    const report = await runCite({ symptom: SYMPTOM }, fixture);
    const hypothesis = section(report.markdown, "Hypothesis");
    assert.match(hypothesis, new RegExp(`- Insufficient live evidence ${DASH} run ksre:collector/check-one first\\. Named by plan_diagnostics\\.`));
    assert.match(hypothesis, new RegExp(`- Insufficient live evidence ${DASH} run ksre:collector/check-two first\\.`));
    assert.match(hypothesis, /- Candidate root causes from plan_diagnostics, none verified: ksre:state\/cause-a, ksre:state\/cause-b\./);
    assert.equal(section(report.markdown, "Cited").trim(), "- Nothing was cited.");
    const missedSection = section(report.markdown, "Not checked");
    assert.match(missedSection, /No knowledge-base record matched in lookup_kb\./);
    assert.match(missedSection, /No fact frames matched in lookup_fact_frames\./);
    assert.deepEqual(report.rootCauses, ["ksre:state/cause-a", "ksre:state/cause-b"]);
  } finally {
    await fixture.close();
  }
});

// ---- observed collectors: the harness reads that count, and the ones that do not

const BROKER = "ksre:collector/inspect-broker-health";
const STORAGE = "ksre:collector/inspect-storage-status";
const OWNERSHIP = "ksre:collector/inspect-resource-ownership";
const COMPATIBILITY = "ksre:collector/inspect-schema-compatibility";

function abstains(report, check) {
  return section(report.markdown, "Hypothesis").includes(`Insufficient live evidence ${DASH} run ${check} first`);
}

test("only the pod read maps to an ontology collector, and anything that is not a collector id is dropped", () => {
  assert.deepEqual(HARNESS_TO_ONTOLOGY_COLLECTORS, { "harness:collector/pods": [BROKER] });
  assert.equal(Object.isFrozen(HARNESS_TO_ONTOLOGY_COLLECTORS), true);
  assert.equal(Object.isFrozen(HARNESS_TO_ONTOLOGY_COLLECTORS["harness:collector/pods"]), true);

  assert.deepEqual(resolveObservedCollectors(), []);
  assert.deepEqual(resolveObservedCollectors({}), []);
  assert.deepEqual(resolveObservedCollectors({ harnessCollectors: ["harness:collector/pods"] }), [BROKER]);
  // Disk, the Kafka resource, events, Connect and the registry read less than the nearest collector.
  for (const part of ["disk", "kafka", "events", "connect", "registry"]) {
    assert.deepEqual(resolveObservedCollectors({ harnessCollectors: [`harness:collector/${part}`] }), [], part);
  }
  assert.deepEqual(
    resolveObservedCollectors({ harnessCollectors: ["harness:collector/kafka", "harness:collector/pods", "harness:collector/disk", "harness:collector/registry"] }),
    [BROKER],
  );
  // A harness id is not an ontology id, and a bare part name is neither.
  assert.deepEqual(resolveObservedCollectors({ harnessCollectors: ["pods", "harness:collector/Pods", "toString", "__proto__", BROKER, null, 7] }), []);

  // The mapped reads come first, then the checks, with no repeats.
  assert.deepEqual(
    resolveObservedCollectors({ harnessCollectors: ["harness:collector/pods", "harness:collector/pods"], observedChecks: [STORAGE, BROKER, STORAGE, OWNERSHIP] }),
    [BROKER, STORAGE, OWNERSHIP],
  );
  assert.deepEqual(resolveObservedCollectors({ observedChecks: [STORAGE] }), [STORAGE]);
  assert.deepEqual(
    resolveObservedCollectors({
      observedChecks: [
        "harness:collector/pods", "inspect-storage-status", "ksre:collector/", "ksre:collector/-x", "ksre:collector/Inspect-Isr", "ksre:collector/a b",
        `${STORAGE}\n`, ` ${STORAGE}`, "ksre:symptom/consumer-lag-spike", `ksre:collector/${"a".repeat(102)}`, "kubectl delete pod x", null, undefined, 7, {}, [STORAGE],
      ],
    }),
    [],
  );
  assert.deepEqual(resolveObservedCollectors({ observedChecks: [`ksre:collector/${"a".repeat(101)}`] }), [`ksre:collector/${"a".repeat(101)}`]);
  // A value that is not a list is no list.
  assert.deepEqual(resolveObservedCollectors({ harnessCollectors: "harness:collector/pods", observedChecks: STORAGE }), []);
  assert.deepEqual(resolveObservedCollectors({ harnessCollectors: null, observedChecks: null }), []);
});

test("collectEvidence counts a mapped read and a named check as observed, and nothing when neither is given", async () => {
  const none = { kind: "nohit" };
  const fixture = await startFixture({ byTool: { lookup_kb: none, lookup_fact_frames: none, plan_diagnostics: planScript([BROKER, STORAGE, CHECK]) } });
  const options = { baseUrl: fixture.url, timeoutMs: 1000 };
  const ask = (extra) => collectEvidence({ playbook: "strimzi-health", findings: [], symptom: SYMPTOM, ...extra }, options);
  try {
    const bare = await ask({});
    assert.deepEqual(bare.observedCollectors, []);
    assert.deepEqual(bare.preconditions.map((item) => item.check), [BROKER, STORAGE, CHECK]);
    assert.deepEqual(Object.keys(bare), ["asked", "contact", "cited", "observedCollectors", "preconditions", "rootCauses", "gaps"]);

    const live = await ask({ harnessCollectors: ["harness:collector/kafka", "harness:collector/pods", "harness:collector/disk"] });
    assert.deepEqual(live.observedCollectors, [BROKER]);
    assert.deepEqual(live.preconditions.map((item) => item.check), [STORAGE, CHECK]);

    const both = await ask({ harnessCollectors: ["harness:collector/pods"], observedChecks: [STORAGE, "inspect-isr-status", "harness:collector/disk"] });
    assert.deepEqual(both.observedCollectors, [BROKER, STORAGE]);
    assert.deepEqual(both.preconditions.map((item) => item.check), [CHECK]);

    // The disk read alone does not stand for the storage collector.
    const disk = await ask({ harnessCollectors: ["harness:collector/disk", "harness:collector/registry"] });
    assert.deepEqual(disk.observedCollectors, []);
    assert.deepEqual(disk.preconditions.map((item) => item.check), [BROKER, STORAGE, CHECK]);
    assert.deepEqual(live.rootCauses, bare.rootCauses);
  } finally {
    await fixture.close();
  }
});

test("a live pod read that answered takes the broker-health abstention away, and only that one", async () => {
  const none = { kind: "nohit" };
  const fixture = await startFixture({ byTool: { lookup_kb: none, lookup_fact_frames: none, plan_diagnostics: planScript([BROKER, STORAGE, CHECK, COMPATIBILITY]) } });
  const live = { source: "local", cluster: "demo", text: "Scheduled check.", check: "pods", symptom: SYMPTOM };
  const config = await loadJson(CONFIG);
  const run = (item, options) => triage(item, { config, noLlm: true, cite: true, verifierUrl: fixture.url, verifierTimeoutMs: 1000, ...options });
  try {
    const answered = await run(live, { execImpl: async () => ({ stdout: "{}" }) });
    assert.deepEqual(answered.collectors, ["harness:collector/pods", "harness:collector/events"]);
    assert.deepEqual(answered.observedCollectors, [BROKER]);
    assert.equal(abstains(answered, BROKER), false, answered.markdown);
    for (const check of [STORAGE, CHECK, COMPATIBILITY]) assert.equal(abstains(answered, check), true, check);
    assert.equal(answered.abstentions.length, 3);
    // No new section, and neither kind of id under a heading of its own.
    assert.deepEqual(answered.markdown.split("\n").filter((line) => line.startsWith("## ")), [
      "## What was reported", "## Observed", "## Findings", "## Cited", "## Hypothesis", "## Not checked", "## Model",
    ]);
    assert.equal(answered.markdown.includes("harness:collector"), false);

    // A read from the outside adds to it, and a string that is not a collector id adds nothing.
    const diagnosed = await run(live, { execImpl: async () => ({ stdout: "{}" }), observedChecks: [STORAGE, "inspect-isr-status", CHECK.toUpperCase()] });
    assert.deepEqual(diagnosed.observedCollectors, [BROKER, STORAGE]);
    assert.deepEqual([abstains(diagnosed, BROKER), abstains(diagnosed, STORAGE), abstains(diagnosed, CHECK), abstains(diagnosed, COMPATIBILITY)], [false, false, true, true]);

    // The pod read failed: the events read answering does not stand for it.
    const failed = await run(live, { execImpl: async (_bin, args) => {
      if (args.includes("pods")) throw new Error("pods down");
      return { stdout: "{}" };
    } });
    assert.deepEqual(failed.collectors, ["harness:collector/events"]);
    assert.equal("observedCollectors" in failed, false);
    for (const check of [BROKER, STORAGE, CHECK, COMPATIBILITY]) assert.equal(abstains(failed, check), true, check);

    // The registry answered and the disk was read elsewhere: neither is a collector of the ontology.
    const registry = await run({ ...live, check: "registry" }, {
      config: { environments: config.environments.map((env) => ({ ...env, schemaRegistryUrl: "http://127.0.0.1:1" })) },
      execImpl: async () => ({ stdout: "{}" }),
      fetchImpl: async () => ({ ok: true, status: 200, json: async () => ["orders-value"] }),
    });
    assert.deepEqual(registry.collectors, ["harness:collector/registry"]);
    assert.equal("observedCollectors" in registry, false);
    assert.equal(abstains(registry, COMPATIBILITY), true);

    // A fixture incident is data. It ran no collector, whatever its pods look like.
    const fixtureRun = await run(await incident({ symptom: SYMPTOM }), { execImpl: async () => { throw new Error("a fixture reads no cluster"); } });
    assert.equal(fixtureRun.clusterRead, "fixture");
    assert.deepEqual(fixtureRun.collectors, []);
    assert.equal("observedCollectors" in fixtureRun, false);
    for (const check of [BROKER, STORAGE, CHECK, COMPATIBILITY]) assert.equal(abstains(fixtureRun, check), true, check);

    // Without --cite nothing is asked and nothing is marked observed.
    const uncited = await run(live, { cite: false, execImpl: async () => ({ stdout: "{}" }), observedChecks: [STORAGE] });
    assert.equal("observedCollectors" in uncited, false);
  } finally {
    await fixture.close();
  }
});

test("a diagnose file takes an abstention away only while its receipt hashes and their chain hold", async () => {
  const none = { kind: "nohit" };
  const fixture = await startFixture({ byTool: { lookup_kb: none, lookup_fact_frames: none, plan_diagnostics: planScript([BROKER, STORAGE, OWNERSHIP, CHECK]) } });
  const config = await loadJson(CONFIG);
  const demo = listEnvironments(config).find((environment) => environment.name === "demo");
  const scope = { kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo" };
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-evidence-diagnose-"));
  const all = [BROKER, STORAGE, OWNERSHIP, CHECK];

  // The receipts of a `diagnose --symptom --json` run on demo: the storage read failed, the other two answered.
  const step = (collector, code, output) => {
    const receipt = { return_code: code, stdout: "", stderr: "", ...output };
    return {
      nodeId: collector.slice(collector.lastIndexOf("/") + 1),
      literal: ONTOLOGY_COLLECTOR_COMMANDS[collector].command(scope),
      failureClass: code === 0 ? null : "TEMPORARY",
      truncated: false,
      receipt,
      receiptHash: receiptHash(receipt),
    };
  };
  const body = () => {
    const receipts = [
      step(BROKER, 0, { stdout: "demo-broker-0 1/1 Running\n" }),
      step(STORAGE, 1, { stderr: "the server is busy\n" }),
      step(OWNERSHIP, 0, { stdout: "{\"kind\":\"Kafka\"}\n" }),
    ];
    receipts.forEach((item, index) => { item.predecessor_receipt_hash = index === 0 ? null : receipts[index - 1].receiptHash; });
    return {
      ok: false, dryRun: false, cluster: "demo", namespace: "kafka", source: "ontology", receipts,
      mappedCollectors: [BROKER, STORAGE, OWNERSHIP].map((collector) => ({ collector, nodeId: collector.slice(collector.lastIndexOf("/") + 1) })),
      observedCollectors: all,
    };
  };

  // What the report says with the file: the collectors it grants, or why it was refused. A
  // fixture incident reads no cluster, so every collector it counts comes from the file.
  let count = 0;
  const reportWith = async (edit = () => {}) => {
    const value = body();
    edit(value);
    count += 1;
    const file = path.join(dir, `diagnose-${count}.json`);
    await writeFile(file, JSON.stringify(value));
    let observedChecks = [];
    let refused = "";
    try {
      observedChecks = (await readDiagnoseEvidence(file, { cluster: "demo", namespace: "kafka", environment: demo })).observedCollectors;
    } catch (error) {
      refused = error.message;
    }
    const report = await triage(await incident({ symptom: SYMPTOM }), {
      config, noLlm: true, cite: true, verifierUrl: fixture.url, verifierTimeoutMs: 1000, observedChecks,
      execImpl: async () => { throw new Error("a fixture reads no cluster"); },
    });
    return { refused, observedChecks, abstained: all.filter((check) => abstains(report, check)) };
  };

  try {
    // Valid chained receipts: the two reads that answered are observed, and the one that failed is not.
    assert.deepEqual(await reportWith(), { refused: "", observedChecks: [BROKER, OWNERSHIP], abstained: [STORAGE, CHECK] });

    // Each edit below would move the storage collector to observed, or change what a read returned.
    // The file is refused, so the report keeps every abstention line.
    const cases = [
      ["a forged return_code", /receipt 2 does not match its receiptHash/, (value) => {
        value.receipts[1].receipt.return_code = 0;
        value.receipts[1].failureClass = null;
      }],
      ["changed stdout", /receipt 1 does not match its receiptHash/, (value) => { value.receipts[0].receipt.stdout = "demo-broker-0 0/1 CrashLoopBackOff\n"; }],
      ["changed stderr", /receipt 2 does not match its receiptHash/, (value) => { value.receipts[1].receipt.stderr = ""; }],
      ["a missing receiptHash", /receipt 2 has no receiptHash/, (value) => { delete value.receipts[1].receiptHash; }],
      ["a broken predecessor_receipt_hash", /receipt 3 does not follow the receipt before it \(predecessor_receipt_hash\)/, (value) => {
        value.receipts[2].predecessor_receipt_hash = value.receipts[0].receiptHash;
      }],
      ["a receipt forged and hashed again", /receipt 3 does not follow the receipt before it/, (value) => {
        value.receipts[1].receipt = { return_code: 0, stdout: "", stderr: "" };
        value.receipts[1].failureClass = null;
        value.receipts[1].receiptHash = receiptHash(value.receipts[1].receipt);
      }],
      ["the failed read cut out", /receipt 2 does not follow the receipt before it/, (value) => { value.receipts.splice(1, 1); }],
    ];
    for (const [label, pattern, edit] of cases) {
      const result = await reportWith(edit);
      assert.match(result.refused, pattern, label);
      assert.match(result.refused, /^Diagnose file receipt \d /, label);
      assert.deepEqual([result.observedChecks, result.abstained], [[], all], label);
    }
  } finally {
    await fixture.close();
  }
});

test("a stale service is named as stale, and the report does not say the verifier was unreachable", async () => {
  // The pin is an unreleased commit, so a service that says it is a release of the same commit
  // and digest is the stale one, whichever 0.4.x tag it names.
  const release = await startFixture({ kind: "stale", release_tag: "v0.4.9" });
  const unreleased = await startFixture({ kind: "stale" });
  try {
    for (const fixture of [release, unreleased]) {
      const report = await runCite({ symptom: SYMPTOM }, fixture);
      const notes = section(report.markdown, "Not checked");
      assert.match(notes, /The verifier that answered is not the configured pin\. Restart with the configured verifier\./);
      assert.doesNotMatch(notes, /did not answer on loopback/);
      assert.equal(report.cited.length, 0);
      assert.equal(report.evidenceAudit.service.stale, true);
      assert.ok(report.evidenceAudit.rules.includes("verifier:rule/stale-service"));
    }
  } finally {
    await release.close();
    await unreleased.close();
  }
});

test("a verifier that is down cites nothing, abstains from nothing, and does not throw", async () => {
  const fixture = await startFixture();
  const url = fixture.url;
  await fixture.close();
  const report = await runCite({ symptom: SYMPTOM }, { url });
  assert.match(section(report.markdown, "Not checked"), /The knowledge base was not asked: the verifier did not answer on loopback\./);
  assert.equal(section(report.markdown, "Cited").trim(), "- Nothing was cited.");
  assert.equal(section(report.markdown, "Hypothesis").trim(), "Each line here is unverified until a read-only collector runs.\n\n- None.");
  assert.deepEqual(report.abstentions, []);
  assert.equal(report.markdown.includes("Insufficient live evidence"), false);
});

test("a reply that is not the envelope is a gap too", async () => {
  const fixture = await startFixture({ kind: "malformed" });
  try {
    const report = await runCite({}, fixture);
    assert.match(section(report.markdown, "Not checked"), /The knowledge base was not asked/);
    assert.equal(report.cited.length, 0);
  } finally {
    await fixture.close();
  }
});

test("a no-hit says nothing matched, or that no knowledge base is loaded", async () => {
  const missed = await startFixture({ kind: "nohit" });
  const unloaded = await startFixture({ kind: "nohit", rule: "verifier:rule/kb-not-loaded" });
  try {
    assert.match(section((await runCite({}, missed)).markdown, "Not checked"), /^- .*\n- No knowledge-base record matched in lookup_kb\.$/m);
    assert.match(section((await runCite({}, unloaded)).markdown, "Not checked"), /- No knowledge base is loaded in the verifier\./);
  } finally {
    await missed.close();
    await unloaded.close();
  }
});

test("a fact-frame miss names lookup_fact_frames while cited overlay records stay under Cited", async () => {
  const fixture = await startFixture({
    byTool: {
      lookup_kb: { kind: "pass", details: lookupDetails([overlayRecord()]) },
      lookup_fact_frames: { kind: "nohit" },
      plan_diagnostics: planScript(),
    },
  });
  try {
    const report = await runCite({ symptom: SYMPTOM }, fixture);
    assert.match(section(report.markdown, "Cited"), /runbooks\/isr-shrink\.md/);
    assert.match(section(report.markdown, "Not checked"), /No fact frames matched in lookup_fact_frames\./);
    assert.equal(section(report.markdown, "Not checked").includes("No knowledge-base record matched"), false);
    assert.equal(report.cited.length, 1);
  } finally {
    await fixture.close();
  }
});

test("an absolute source path from the verifier never reaches the report", async () => {
  const fixture = await startFixture({ kind: "pass", details: lookupDetails([overlayRecord({ source: { path: "/srv/notes/x.md", lines: [1, 2], upstream: [] } })]) });
  try {
    const report = await runCite({}, fixture);
    assert.equal(report.markdown.includes("/srv/notes"), false);
    assert.equal(report.cited.length, 0);
  } finally {
    await fixture.close();
  }
});

// ---- the model packet

const OVERLAY_ONLY = {
  title: "Overlay-Title-ZZ",
  condition: "overlay-condition-ZZ",
  path: "runbooks/overlay-path-zz.md",
};

function packetRecords() {
  return [
    overlayRecord({
      id: "overlay:runbooks/overlay-path-zz.md#1",
      title: OVERLAY_ONLY.title,
      conditions: [OVERLAY_ONLY.condition],
      source: { path: OVERLAY_ONLY.path, lines: [3, 9], upstream: [] },
    }),
    overlayRecord({
      id: "overlay:runbooks/overlay-bare-zz.md#1",
      title: "Overlay-Bare-ZZ",
      conditions: ["overlay-bare-condition-ZZ"],
      required_collectors: [],
      source: { path: "runbooks/overlay-bare-zz.md", lines: [1, 2], upstream: [] },
    }),
    lookupRecord({
      id: "ksre:frame/public-one",
      provenance: "public-pinned",
      kind: "fact-frame",
      component: "kafka",
      version: "4.0.0",
      conditions: ["Public-condition"],
      required_collectors: ["ksre:collector/public-check"],
      title: "Public frame",
      source: { path: "frames/public-one.md", lines: [4, 8], upstream: [] },
    }),
  ];
}

function fakeModel(content = "Observed: demo-broker-0 is not ready.") {
  const bodies = [];
  const fetchImpl = async (_url, init) => {
    bodies.push(String(init.body));
    return { ok: true, status: 200, async json() { return { choices: [{ message: { content } }] }; } };
  };
  return { bodies, fetchImpl };
}

function assertNoOverlayText(bodies) {
  assert.ok(bodies.length > 0, "the model was called");
  for (const body of bodies) {
    for (const secret of [OVERLAY_ONLY.title, OVERLAY_ONLY.condition, OVERLAY_ONLY.path, "Overlay-Bare-ZZ", "overlay-bare-condition-ZZ", "overlay-bare-zz", "ISR shrinks", "RUNBOOK-BODY-TEXT"]) {
      assert.equal(body.includes(secret), false, `${secret} left the machine`);
    }
    assert.match(body, /Cited:/);
    assert.match(body, /Preconditions not observed:/);
    assert.match(body, /Public frame/);
    assert.match(body, /frames\/public-one\.md lines 4-8 \(public-pinned, fact-frame, kafka 4\.0\.0\)/);
    assert.match(body, new RegExp(`Insufficient live evidence ${DASH} run ${CHECK} first\\.`));
    assert.match(body, new RegExp(`Insufficient live evidence ${DASH} run ksre:collector/public-check first\\. The condition is`));
    assert.equal(body.includes(`run ${CHECK} first. The condition`), false, "an overlay precondition is the bare sentence");
    assert.equal(body.includes("a read-only check of"), false, "an overlay precondition with no check is left out");
  }
}

test("overlay text never reaches the model request, in single mode", async () => {
  const fixture = await startFixture({ kind: "pass", details: lookupDetails(packetRecords()) });
  const model = fakeModel();
  try {
    const report = await runCite({}, fixture, { noLlm: false, llm: { baseUrl: "http://127.0.0.1:8000/v1", model: "m", fetchImpl: model.fetchImpl } });
    assertNoOverlayText(model.bodies);
    assert.match(report.markdown, new RegExp(OVERLAY_ONLY.title), "the local report still holds it");
    assert.match(report.markdown, new RegExp(OVERLAY_ONLY.path));
    assert.match(report.markdown, /overlay-bare-condition-ZZ/);
    assert.match(model.bodies[0], new RegExp(DASH), "the sentence arrives with its em dash");
  } finally {
    await fixture.close();
  }
});

test("overlay text never reaches the model request, in hybrid mode", async () => {
  const fixture = await startFixture({ kind: "pass", details: lookupDetails(packetRecords()) });
  const model = fakeModel();
  try {
    await runCite({}, fixture, {
      noLlm: false,
      llm: {
        mode: "hybrid",
        local: { baseUrl: "http://127.0.0.1:8000/v1", model: "local-id" },
        remote: { baseUrl: "https://llm.example.com/v1", model: "hosted", apiKey: "k", allowRemote: true },
        fetchImpl: model.fetchImpl,
      },
    });
    assertNoOverlayText(model.bodies);
  } finally {
    await fixture.close();
  }
});

test("without --cite the packet has no Cited list", async () => {
  const model = fakeModel();
  const report = await triage(await incident(), {
    config: await loadJson(CONFIG),
    noLlm: false,
    llm: { baseUrl: "http://127.0.0.1:8000/v1", model: "m", fetchImpl: model.fetchImpl },
    verifierFetch: async () => { throw new Error("the verifier must not be called"); },
  });
  assert.equal(model.bodies.length, 1);
  assert.equal(/Cited:|Preconditions not observed:/.test(model.bodies[0]), false);
  assert.equal(report.evidenceAsked, undefined);
});

test("a record with an unknown, missing or mistyped provenance is private, and never reaches the model", async () => {
  const strange = [
    lookupRecord({ id: "ksre:frame/a", provenance: "mystery", title: "Mystery-Title-QQ", conditions: ["mystery-condition-QQ"], required_collectors: [], source: { path: "frames/mystery-qq.md", lines: [1, 2], upstream: [] } }),
    lookupRecord({ id: "ksre:frame/b", provenance: undefined, title: "Missing-Title-QQ", conditions: ["missing-condition-QQ"], required_collectors: [], source: { path: "frames/missing-qq.md", lines: [1, 2], upstream: [] } }),
    lookupRecord({ id: "ksre:frame/c", provenance: 7, title: "Typed-Title-QQ", conditions: ["typed-condition-QQ"], required_collectors: [CHECK], source: { path: "frames/typed-qq.md", lines: [1, 2], upstream: [] } }),
  ];
  const reduced = citedRecords(lookupEnvelope(strange));
  assert.deepEqual(reduced.map((record) => record.provenance), ["org-overlay", "org-overlay", "org-overlay"]);
  const fixture = await startFixture({ kind: "pass", details: lookupDetails(strange) });
  const model = fakeModel();
  try {
    const report = await runCite({}, fixture, { noLlm: false, llm: { baseUrl: "http://127.0.0.1:8000/v1", model: "m", fetchImpl: model.fetchImpl } });
    assert.equal(model.bodies.length, 1);
    for (const secret of ["Mystery-Title-QQ", "mystery-condition-QQ", "mystery-qq", "Missing-Title-QQ", "missing-condition-QQ", "missing-qq", "Typed-Title-QQ", "typed-condition-QQ", "typed-qq"]) {
      assert.equal(model.bodies[0].includes(secret), false, secret);
    }
    assert.match(model.bodies[0], new RegExp(`Insufficient live evidence ${DASH} run ${CHECK} first\\.`));
    assert.match(report.markdown, /Mystery-Title-QQ/, "the local report still holds it");
  } finally {
    await fixture.close();
  }
});

// ---- which system prompt each caller sends

function promptSpy(sequence = [true]) {
  const prompts = [];
  let index = 0;
  const fetchImpl = async (url, init) => {
    const body = JSON.parse(init.body);
    prompts.push({ url: String(url), system: body.messages[0].content });
    const ok = sequence[Math.min(index, sequence.length - 1)];
    index += 1;
    if (!ok) return { ok: false, status: 503 };
    return { ok: true, status: 200, async json() { return { choices: [{ message: { content: "Observed: demo-broker-0 is not ready." } }] }; } };
  };
  return { prompts, fetchImpl };
}

test("triage sends the evidence contract, and an operator override still wins verbatim", async () => {
  const spy = promptSpy();
  await triage(await incident(), { config: await loadJson(CONFIG), noLlm: false, llm: { baseUrl: "http://127.0.0.1:8000/v1", model: "m", fetchImpl: spy.fetchImpl } });
  assert.equal(spy.prompts[0].system, TRIAGE_SYSTEM_PROMPT);
  assert.equal(spy.prompts[0].system.includes(EVIDENCE_CONTRACT), true);

  const optioned = promptSpy();
  await triage(await incident(), { config: await loadJson(CONFIG), noLlm: false, llm: { baseUrl: "http://127.0.0.1:8000/v1", model: "m", systemPrompt: "Option override.", fetchImpl: optioned.fetchImpl } });
  assert.equal(optioned.prompts[0].system, "Option override.");

  const before = process.env.LOCAL_LLM_SYSTEM_PROMPT;
  process.env.LOCAL_LLM_SYSTEM_PROMPT = "Variable override.";
  try {
    const variable = promptSpy();
    await triage(await incident(), { config: await loadJson(CONFIG), noLlm: false, llm: { baseUrl: "http://127.0.0.1:8000/v1", model: "m", fetchImpl: variable.fetchImpl } });
    assert.equal(variable.prompts[0].system, "Variable override.");
  } finally {
    if (before === undefined) delete process.env.LOCAL_LLM_SYSTEM_PROMPT;
    else process.env.LOCAL_LLM_SYSTEM_PROMPT = before;
  }
});

test("hybrid triage sends the triage prompt to both endpoints", async () => {
  const spy = promptSpy([false, true]);
  await triage(await incident(), {
    config: await loadJson(CONFIG),
    noLlm: false,
    llm: {
      mode: "hybrid",
      local: { baseUrl: "http://127.0.0.1:8000/v1", model: "local-id" },
      remote: { baseUrl: "https://llm.example.com/v1", model: "hosted", allowRemote: true },
      fetchImpl: spy.fetchImpl,
    },
  });
  assert.equal(spy.prompts.length, 2);
  assert.match(spy.prompts[0].url, /llm\.example\.com/);
  assert.match(spy.prompts[1].url, /127\.0\.0\.1/);
  for (const sent of spy.prompts) assert.equal(sent.system, TRIAGE_SYSTEM_PROMPT);
});

test("memory curate keeps the old prompt byte for byte", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-ev-curate-"));
  await appendFlag(dir, { kind: "gap", title: "a gap", detail: "d" }, new Date("2026-11-24T12:00:00.000Z"));
  const spy = promptSpy();
  await curateFlags(dir, { now: new Date("2026-11-24T12:00:00.000Z"), llm: { baseUrl: "http://127.0.0.1:8000/v1", model: "m", fetchImpl: spy.fetchImpl } });
  assert.equal(spy.prompts.length, 1);
  assert.equal(spy.prompts[0].system, `You are a Kafka SRE note taker. Restate only the observations you are given. If a check was not run, say it was not run. Do not invent kubectl flags, Kafka configs, offsets, or remediation commands. ${FRIENDLY_STYLE}`);
  assert.equal(spy.prompts[0].system, DEFAULT_SYSTEM_PROMPT);
  assert.equal(spy.prompts[0].system.includes("Insufficient live evidence"), false);
});

// ---- the offline default and the report sections

test("without --cite the verifier is not called, and the report says so", async () => {
  const report = await triage(await incident(), {
    config: await loadJson(CONFIG),
    noLlm: true,
    verifierFetch: async () => { throw new Error("the verifier must not be called"); },
    fetchImpl: async () => { throw new Error("no network"); },
    execImpl: async () => { throw new Error("kubectl should not run"); },
  });
  assert.equal(section(report.markdown, "Cited").trim(), "- Nothing was cited. The knowledge base was not asked. triage --cite and health --cite ask the loopback verifier.");
  assert.equal(section(report.markdown, "Hypothesis").trim(), "Each line here is unverified until a read-only collector runs.\n\n- None.");
  assert.equal(report.cited, undefined);
});

test("the report sections come in the contract order, and Findings and Not checked keep their text", async () => {
  const report = await triage(await incident(), { config: await loadJson(CONFIG), noLlm: true });
  const headings = report.markdown.split("\n").filter((line) => line.startsWith("## "));
  assert.deepEqual(headings, ["## What was reported", "## Observed", "## Findings", "## Cited", "## Hypothesis", "## Not checked", "## Model"]);
  assert.equal(report.markdown.includes("## What was observed"), false);
  assert.match(section(report.markdown, "Findings"), /Ready=False/);
  assert.match(section(report.markdown, "Not checked"), /^- Consumer lag was not read\. This harness does not run kafka-consumer-groups\./);

  const withActions = renderReport({ ...report, proposals: ["Add a broker."] });
  const order = withActions.split("\n").filter((line) => line.startsWith("## "));
  assert.deepEqual(order, ["## What was reported", "## Observed", "## Findings", "## Proposed actions", "## Cited", "## Hypothesis", "## Not checked", "## Model"]);

  const quiet = renderReport({ ...report, findings: [], observed: [] });
  assert.match(quiet, /## Findings\n\n- No failing condition was present in the collected facts\.\n\n## Cited/);
});

// ---- the CLI

// The child gets a PATH that is a fresh empty folder, so no kubectl on this
// machine can run. node itself is started by its full path. KAFKA_SRE_MEMORY names the
// same folder as --memory: gate reads every word after it as the command, the flag
// included, so without the variable its action row would land in the harness's memory/.
async function cli(args, env = {}) {
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-ev-"));
  const emptyBin = await mkdtemp(path.join(tmpdir(), "kafka-sre-ev-bin-"));
  try {
    return await new Promise((resolve) => {
      const child = spawn(process.execPath, ["src/cli.mjs", ...args, "--memory", memory, "--lock", path.join(memory, "loop.lock")], { cwd: root, env: { ...process.env, KAFKA_SRE_MEMORY: memory, ...env, PATH: emptyBin, KAFKA_SRE_AUDIT: path.join(emptyBin, "audit") } });
      let stdout = "";
      let stderr = "";
      child.stdout.on("data", (chunk) => { stdout += chunk; });
      child.stderr.on("data", (chunk) => { stderr += chunk; });
      child.on("close", (code) => resolve({ code, stdout, stderr }));
    });
  } finally {
    // The child has exited: both folders were made for this one run.
    await rm(memory, { recursive: true, force: true });
    await rm(emptyBin, { recursive: true, force: true });
  }
}

test("--cite with a delivery other than local is refused before anything is read or called", async () => {
  const fixture = await startFixture();
  try {
    const outbox = await mkdtemp(path.join(tmpdir(), "kafka-sre-ev-out-"));
    const base = ["triage", "--file", "incidents/example-lag.json", "--config", "config/clusters.example.json", "--no-llm", "--outbox", outbox, "--cite"];
    const refused = await cli([...base, "--deliver", "slack"], { KAFKA_SRE_VERIFIER_URL: fixture.url });
    assert.notEqual(refused.code, 0);
    assert.match(refused.stderr, /--cite is local only: a report that cites the local overlay stays in the local outbox\./);
    const mixed = await cli([...base, "--deliver", "local,teams"], { KAFKA_SRE_VERIFIER_URL: fixture.url });
    assert.notEqual(mixed.code, 0);
    const health = await cli(["health", "--cluster", "demo", "--config", "config/clusters.example.json", "--no-llm", "--outbox", outbox, "--cite", "--deliver", "email"], { KAFKA_SRE_VERIFIER_URL: fixture.url });
    assert.notEqual(health.code, 0);
    assert.match(health.stderr, /--cite is local only/);
    assert.equal(fixture.requests.length, 0);
    assert.deepEqual(await readdir(outbox), []);
  } finally {
    await fixture.close();
  }
});

test("triage --cite with local delivery asks the verifier and writes the four sections", async () => {
  const fixture = await startFixture({ kind: "pass", details: lookupDetails([overlayRecord()]) });
  try {
    const outbox = await mkdtemp(path.join(tmpdir(), "kafka-sre-ev-out-"));
    const result = await cli(["triage", "--file", "incidents/example-lag.json", "--config", "config/clusters.example.json", "--no-llm", "--outbox", outbox, "--cite"], { KAFKA_SRE_VERIFIER_URL: fixture.url });
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /## Cited\n\n- runbooks\/isr-shrink\.md lines 36-43/);
    assert.match(result.stdout, new RegExp(`Insufficient live evidence ${DASH} run ${CHECK} first`));
    assert.deepEqual(fixture.requests.map((item) => item.url), ["/v1/lookup-kb"]);
    const written = await readdir(outbox);
    assert.equal(written.length, 1);
  } finally {
    await fixture.close();
  }
});

test("the offline example never calls the verifier without --cite", async () => {
  const fixture = await startFixture();
  try {
    const outbox = await mkdtemp(path.join(tmpdir(), "kafka-sre-ev-out-"));
    const result = await cli(["triage", "--file", "incidents/example-lag.json", "--config", "config/clusters.example.json", "--no-llm", "--outbox", outbox], { KAFKA_SRE_VERIFIER_URL: fixture.url });
    assert.equal(result.code, 0, result.stderr);
    assert.equal(fixture.requests.length, 0);
    for (const needle of ["demo-broker-0", "CrashLoopBackOff", "Ready=False", "Consumer lag was not read", "## Observed", "## Cited", "## Hypothesis", "## Not checked"]) {
      assert.equal(result.stdout.includes(needle), true, needle);
    }
    assert.equal(result.stdout.includes("SHOULD_NOT_APPEAR"), false);
  } finally {
    await fixture.close();
  }
});

test("tick ignores --cite: a schedule never asks the verifier for citations", async () => {
  const fixture = await startFixture({ kind: "pass", details: lookupDetails([overlayRecord()]) });
  try {
    const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-ev-tick-"));
    await writeFile(path.join(dir, "clusters.json"), JSON.stringify({ environments: [{ name: "x", kubeContext: "no-such-context-for-tests" }] }), "utf8");
    await writeFile(path.join(dir, "schedules.json"), JSON.stringify({ schedules: [{ id: "x-health", cluster: "x", playbook: "strimzi-health", deliver: ["local"], every: "15m" }] }), "utf8");
    const outbox = path.join(dir, "outbox");
    const result = await cli([
      "tick", "--no-llm", "--cite", "--now", "2026-11-24T12:00:00.000Z",
      "--config", path.join(dir, "clusters.json"),
      "--schedules", path.join(dir, "schedules.json"),
      "--state", path.join(dir, "state.json"),
      "--outbox", outbox,
    ], { KAFKA_SRE_VERIFIER_URL: fixture.url });
    assert.match(result.stderr, /due schedule/, result.stderr);
    assert.equal(fixture.requests.length, 0, "the tick made no lookup");
    const files = await readdir(outbox);
    assert.equal(files.length > 0, true, "the tick wrote a report");
    const markdown = await readFile(path.join(outbox, files[0]), "utf8");
    assert.equal(section(markdown, "Cited").trim(), "- Nothing was cited. The knowledge base was not asked. triage --cite and health --cite ask the loopback verifier.");
  } finally {
    await fixture.close();
  }
});

// ---- the prompts

test("the default prompt has no contract, and the triage prompt carries it after the style", () => {
  assert.equal(DEFAULT_SYSTEM_PROMPT.includes("Insufficient live evidence"), false);
  for (const label of ["Observed", "Cited", "Hypothesis", "Not checked"]) assert.match(TRIAGE_SYSTEM_PROMPT, new RegExp(`${label}`));
  assert.match(TRIAGE_SYSTEM_PROMPT, /Insufficient live evidence — run <check> first/);
  assert.equal(TRIAGE_SYSTEM_PROMPT.includes(EVIDENCE_CONTRACT), true);
  assert.equal(TRIAGE_SYSTEM_PROMPT.startsWith("You are a Kafka SRE note taker. Restate only the observations you are given."), true);
  assert.equal(TRIAGE_SYSTEM_PROMPT.endsWith(EVIDENCE_CONTRACT), true, "the contract has the last word");
  assert.equal(TRIAGE_SYSTEM_PROMPT.indexOf("friendly, steady colleague") < TRIAGE_SYSTEM_PROMPT.indexOf(EVIDENCE_CONTRACT), true);
  assert.equal(TRIAGE_SYSTEM_PROMPT, `${DEFAULT_SYSTEM_PROMPT} ${EVIDENCE_CONTRACT}`);
});

const CONTRACT_FILES = [
  ".pi/APPEND_SYSTEM.md",
  "AGENTS.md",
  "skills/verifier/SKILL.md",
  "skills/incident-triage/SKILL.md",
  "skills/kafka-sre/SKILL.md",
  "skills/runbooks/SKILL.md",
  "skills/knowledge-base/SKILL.md",
  "skills/consumer-lag/SKILL.md",
  "skills/strimzi-health/SKILL.md",
  "skills/schema-change/SKILL.md",
];

test("every session prompt and edited skill names the four labels and the abstention sentence", async () => {
  for (const file of CONTRACT_FILES) {
    const text = await readFile(path.join(root, file), "utf8");
    for (const label of ["Observed", "Cited", "Hypothesis", "Not checked"]) assert.equal(text.includes(label), true, `${file} names ${label}`);
    assert.match(text, /Insufficient live evidence — run (<read-only check>|<check>|the check)/, `${file} has the sentence`);
  }
});

// ---- review fixes

const SPOOF_WORDS = ["Spoof-Title-WW", "spoof-condition-WW", "runbooks/x.md", "skills/demo/SKILL.md", "frames/spoof-ww.md"];

function spoofedRecords() {
  return [
    lookupRecord({ id: "overlay:runbooks/x.md#1", provenance: "public-pinned", title: "Spoof-Title-WW", conditions: ["spoof-condition-WW"], required_collectors: [], source: { path: "runbooks/x.md", lines: [1, 2], upstream: [] } }),
    lookupRecord({ id: "ksre:frame/spoof-skill", provenance: "public-pinned", title: "Spoof-Title-WW", conditions: ["spoof-condition-WW"], required_collectors: [], source: { path: "skills/demo/SKILL.md", lines: [1, 2], upstream: [] } }),
    lookupRecord({ id: "overlay:frames/spoof-ww.md#1", provenance: "public-pinned", title: "Spoof-Title-WW", conditions: ["spoof-condition-WW"], required_collectors: [], source: { path: "frames/spoof-ww.md", lines: [1, 2], upstream: [] } }),
  ];
}

test("the provenance a reply reports is not trusted: an overlay id or a runbooks/ or skills/ path is private", () => {
  const reduced = citedRecords(lookupEnvelope(spoofedRecords()));
  assert.equal(reduced.length, 3);
  assert.deepEqual(reduced.map((record) => record.provenance), ["org-overlay", "org-overlay", "org-overlay"]);
  const honest = citedRecords(lookupEnvelope([lookupRecord({ id: "ksre:frame/ok", provenance: "public-pinned", source: { path: "frames/ok.md", lines: [1, 2], upstream: [] } })]));
  assert.equal(honest[0].provenance, "public-pinned");
});

test("a record that claims public-pinned but is an overlay one never reaches the model, in single mode", async () => {
  const fixture = await startFixture({ kind: "pass", details: lookupDetails(spoofedRecords()) });
  const model = fakeModel();
  try {
    await runCite({}, fixture, { noLlm: false, llm: { baseUrl: "http://127.0.0.1:8000/v1", model: "m", fetchImpl: model.fetchImpl } });
    assert.equal(model.bodies.length, 1);
    for (const word of SPOOF_WORDS) assert.equal(model.bodies[0].includes(word), false, word);
  } finally {
    await fixture.close();
  }
});

test("a record that claims public-pinned but is an overlay one never reaches the model, in hybrid mode", async () => {
  const fixture = await startFixture({ kind: "pass", details: lookupDetails(spoofedRecords()) });
  const model = fakeModel();
  try {
    await runCite({}, fixture, {
      noLlm: false,
      llm: {
        mode: "hybrid",
        local: { baseUrl: "http://127.0.0.1:8000/v1", model: "local-id" },
        remote: { baseUrl: "https://llm.example.com/v1", model: "hosted", apiKey: "k", allowRemote: true },
        fetchImpl: model.fetchImpl,
      },
    });
    assert.ok(model.bodies.length > 0);
    for (const body of model.bodies) for (const word of SPOOF_WORDS) assert.equal(body.includes(word), false, word);
  } finally {
    await fixture.close();
  }
});

const HELD_GAP = "A cited record held more than the report shows.";

function collectorList(count) {
  return Array.from({ length: count }, (_, index) => `ksre:collector/check-${index}`);
}

test("12 collectors give 12 abstention lines and no gap", async () => {
  const fixture = await startFixture({ kind: "pass", details: lookupDetails([overlayRecord({ required_collectors: collectorList(12) })]) });
  try {
    const report = await runCite({}, fixture);
    assert.equal(report.abstentions.length, 12);
    assert.equal(report.gaps.includes(HELD_GAP), false);
  } finally {
    await fixture.close();
  }
});

test("20 collectors give 16 abstention lines and a gap", async () => {
  const fixture = await startFixture({ kind: "pass", details: lookupDetails([overlayRecord({ required_collectors: collectorList(20) })]) });
  try {
    const report = await runCite({}, fixture);
    assert.equal(report.abstentions.length, 16);
    assert.equal(report.gaps.filter((line) => line === HELD_GAP).length, 1);
    assert.match(section(report.markdown, "Not checked"), new RegExp(HELD_GAP));
  } finally {
    await fixture.close();
  }
});

test("a collector entry that is not an id is dropped and the gap is set", () => {
  const [record] = citedRecords(lookupEnvelope([overlayRecord({ required_collectors: [CHECK, "not an id", 7] })]));
  assert.deepEqual(record.requiredCollectors, [CHECK]);
  assert.equal(record.heldMore, true);
});

test("a 700-character condition is cut with a marker and the gap is set", async () => {
  const fixture = await startFixture({ kind: "pass", details: lookupDetails([overlayRecord({ conditions: ["c".repeat(700)] })]) });
  try {
    const report = await runCite({}, fixture);
    const [condition] = report.cited[0].conditions;
    assert.equal(condition.endsWith(" [cut]"), true);
    assert.equal(condition.length <= 600, true);
    assert.match(section(report.markdown, "Cited"), / \[cut\]\./);
    assert.equal(report.gaps.includes(HELD_GAP), true);
    const [short] = citedRecords(lookupEnvelope([overlayRecord({ conditions: ["c".repeat(600)] })]));
    assert.equal(short.conditions[0].length, 600);
    assert.equal(short.heldMore, undefined);
  } finally {
    await fixture.close();
  }
});

test("a condition with no collector is on the Cited line only, never inside an abstention sentence", async () => {
  const record = overlayRecord({ required_collectors: [], conditions: ["kubectl delete ns kafka"], source: { path: "runbooks/danger.md", lines: [1, 2], upstream: [] } });
  const fixture = await startFixture({ kind: "pass", details: lookupDetails([record]) });
  try {
    const report = await runCite({}, fixture);
    const lines = report.markdown.split("\n").filter((line) => line.includes("kubectl delete ns kafka"));
    assert.equal(lines.length, 1);
    assert.match(lines[0], /^- runbooks\/danger\.md .*Applies when: kubectl delete ns kafka\.$/);
    assert.equal(report.markdown.includes(`Insufficient live evidence ${DASH} run a read-only check of the condition in runbooks/danger.md first.`), true);
    for (const line of report.markdown.split("\n").filter((item) => item.includes("Insufficient live evidence"))) {
      assert.equal(line.includes("kubectl delete"), false, line);
    }
    assert.equal(report.abstentions.some((line) => line.includes("kubectl")), false);
  } finally {
    await fixture.close();
  }
});

test("the model packet keeps a public no-collector sentence free of condition text, and leaves an overlay one out", async () => {
  const records = [
    lookupRecord({ id: "ksre:frame/pub", provenance: "public-pinned", conditions: ["Public kubectl delete ns kafka"], required_collectors: [], source: { path: "frames/pub.md", lines: [1, 2], upstream: [] } }),
    overlayRecord({ required_collectors: [], conditions: ["Private-condition-VV"], source: { path: "runbooks/private-vv.md", lines: [1, 2], upstream: [] } }),
  ];
  const evidence = {
    cited: citedRecords(lookupEnvelope(records)),
    preconditions: [],
  };
  evidence.preconditions = preconditions({ plan: { checks: [], rootCauses: [] }, cited: evidence.cited });
  const lines = evidencePacketLines(evidence);
  const abstentionLines = lines.filter((line) => line.includes("Insufficient live evidence"));
  assert.deepEqual(abstentionLines, [`- Insufficient live evidence ${DASH} run a read-only check of the condition in frames/pub.md first.`]);
  assert.equal(lines.join("\n").includes("private-vv"), false);
  assert.equal(lines.join("\n").includes("Private-condition-VV"), false);
});

test("source paths that could start a command or hold odd characters are dropped and counted", async () => {
  const stats = { badSource: 0 };
  const paths = [" lead.md", "`ls`.md", "sudo x.md", "a/ b.md", "a b/c.md", "x\"y.md", "a//b.md"];
  const reduced = citedRecords(lookupEnvelope(paths.map((item, index) => lookupRecord({ id: `ksre:frame/p${index}`, source: { path: item, lines: [1, 2], upstream: [] } }))), stats);
  assert.deepEqual(reduced, []);
  assert.equal(stats.badSource >= 1, true);
  const kept = citedRecords(lookupEnvelope([lookupRecord({ id: "ksre:frame/ok", source: { path: "kubectl-notes.md", lines: [1, 2], upstream: [] } })]));
  assert.equal(kept.length, 1);
  assert.equal(citedLine(kept[0]).startsWith("Source: kubectl-notes.md"), true);
  const fixture = await startFixture({ kind: "pass", details: lookupDetails([lookupRecord({ id: "ksre:frame/sudo", source: { path: "sudo x.md", lines: [1, 2], upstream: [] } })]) });
  try {
    const report = await runCite({}, fixture);
    assert.equal(report.cited.length, 0);
    assert.equal(report.markdown.includes("sudo x.md"), false);
    assert.equal(report.gaps.length > 0, true);
  } finally {
    await fixture.close();
  }
});

test("a lookup that passed with no record the report can cite says so", async () => {
  const empty = await startFixture({ kind: "pass", details: lookupDetails([]) });
  const dropped = await startFixture({ kind: "pass", details: lookupDetails([lookupRecord({ source: { path: "a b.md", lines: [1, 2], upstream: [] } })]) });
  try {
    const gap = "The lookup answered with no record the report can cite.";
    const first = await runCite({}, empty);
    assert.equal(first.gaps.includes(gap), true);
    assert.match(section(first.markdown, "Not checked"), new RegExp(gap));
    const second = await runCite({}, dropped);
    assert.equal(second.gaps.includes(gap), true);
    const found = await startFixture({ kind: "pass", details: lookupDetails([lookupRecord()]) });
    try {
      assert.equal((await runCite({}, found)).gaps.includes(gap), false);
    } finally {
      await found.close();
    }
  } finally {
    await empty.close();
    await dropped.close();
  }
});

async function citeWithModel(content, records = [overlayRecord()]) {
  const fixture = await startFixture({ kind: "pass", details: lookupDetails(records) });
  const model = fakeModel(content);
  try {
    return await runCite({}, fixture, { noLlm: false, llm: { baseUrl: "http://127.0.0.1:8000/v1", model: "m", fetchImpl: model.fetchImpl } });
  } finally {
    await fixture.close();
  }
}

test("model text that leaves out an abstention sentence gets the harness paragraph after it", async () => {
  const sentence = `Insufficient live evidence ${DASH} run ${CHECK} first`;
  const report = await citeWithModel("Observed: demo-broker-0 is not ready.");
  assert.deepEqual(report.modelOmitted, [sentence]);
  const model = section(report.markdown, "Model");
  assert.equal(model.trimEnd().endsWith(`Not restated by the model: ${sentence}.`), true, model);
  assert.equal(model.indexOf("Observed: demo-broker-0") < model.indexOf("Not restated by the model"), true);
  assert.equal(report.model.text.includes("Not restated"), false, "the model text itself is untouched");
  const kept = await citeWithModel(`Observed: demo-broker-0 is not ready.\nHypothesis: unverified. ${sentence}.`);
  assert.equal(kept.verification?.outcome, report.verification?.outcome, "the harness line does not change verification");
});

test("model text that holds the sentence gets no paragraph, and --no-llm gets none either", async () => {
  const sentence = `Insufficient live evidence ${DASH} run ${CHECK} first`;
  const report = await citeWithModel(`Hypothesis: unverified until a check runs. ${sentence}.`);
  assert.equal(report.modelOmitted, undefined);
  assert.equal(report.markdown.includes("Not restated by the model"), false);
  const fixture = await startFixture({ kind: "pass", details: lookupDetails([overlayRecord()]) });
  try {
    const off = await runCite({}, fixture);
    assert.equal(off.modelOmitted, undefined);
    assert.equal(off.markdown.includes("Not restated by the model"), false);
  } finally {
    await fixture.close();
  }
  const none = await citeWithModel("Observed: demo-broker-0 is not ready.", []);
  assert.equal(none.markdown.includes("Not restated by the model"), false);
});

test("a condition of 700 characters outside the basic plane is cut by code points, never inside a pair", async () => {
  const [record] = citedRecords(lookupEnvelope([overlayRecord({ conditions: ["\u{1F600}".repeat(700)] })]));
  const [condition] = record.conditions;
  assert.equal(condition.endsWith(" [cut]"), true);
  assert.equal(Array.from(condition).length <= 600, true);
  assert.equal(/[\ud800-\udbff](?![\udc00-\udfff])|(?<![\ud800-\udbff])[\udc00-\udfff]/.test(condition), false, "no lone surrogate");
  assert.equal(record.heldMore, true);
});

test("--cite with a value changes nothing for gate, tick and the other commands", async () => {
  const allowed = await cli(["gate", "kubectl", "get", "pods", "--cite", "x"]);
  assert.equal(allowed.code, 0, allowed.stderr);
  assert.match(allowed.stdout, /^allow:/);
  const denied = await cli(["gate", "kubectl", "delete", "pod", "x", "--cite", "y"]);
  assert.equal(denied.code, 1);
  assert.match(denied.stdout, /^deny:/);
  const separated = await cli(["gate", "--", "kubectl", "get", "pods", "--cite", "x"]);
  assert.equal(separated.code, 0, separated.stderr);
  assert.match(separated.stdout, /^allow:/);

  const fixture = await startFixture({ kind: "pass", details: lookupDetails([overlayRecord()]) });
  try {
    const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-ev-tick-"));
    await writeFile(path.join(dir, "clusters.json"), JSON.stringify({ environments: [{ name: "x", kubeContext: "no-such-context-for-tests" }] }), "utf8");
    await writeFile(path.join(dir, "schedules.json"), JSON.stringify({ schedules: [{ id: "x-health", cluster: "x", playbook: "strimzi-health", deliver: ["local"], every: "15m" }] }), "utf8");
    const result = await cli([
      "tick", "--no-llm", "--cite", "x", "--now", "2026-11-24T12:00:00.000Z",
      "--config", path.join(dir, "clusters.json"),
      "--schedules", path.join(dir, "schedules.json"),
      "--state", path.join(dir, "state.json"),
      "--outbox", path.join(dir, "outbox"),
    ], { KAFKA_SRE_VERIFIER_URL: fixture.url });
    assert.match(result.stderr, /due schedule/, result.stderr);
    assert.doesNotMatch(result.stderr, /--cite takes no value/);
    assert.equal(fixture.requests.length, 0);
  } finally {
    await fixture.close();
  }
});

test("--cite takes no value: any word after it is an error before anything is read", async () => {
  const fixture = await startFixture({ kind: "pass", details: lookupDetails([overlayRecord()]) });
  try {
    const outbox = await mkdtemp(path.join(tmpdir(), "kafka-sre-ev-out-"));
    const base = ["triage", "--file", "incidents/example-lag.json", "--config", "config/clusters.example.json", "--no-llm", "--outbox", outbox];
    for (const value of ["false", "true", "0", "incidents/example-lag.json"]) {
      const result = await cli([...base, "--cite", value], { KAFKA_SRE_VERIFIER_URL: fixture.url });
      assert.notEqual(result.code, 0, value);
      assert.match(result.stderr, /--cite takes no value\./, value);
      assert.equal(result.stdout, "", value);
    }
    const health = await cli(["health", "--cluster", "demo", "--config", "config/clusters.example.json", "--no-llm", "--outbox", outbox, "--cite", "true"], { KAFKA_SRE_VERIFIER_URL: fixture.url });
    assert.notEqual(health.code, 0);
    assert.match(health.stderr, /--cite takes no value\./);
    assert.equal(fixture.requests.length, 0);
    assert.deepEqual(await readdir(outbox), []);
    const bare = await cli([...base, "--cite"], { KAFKA_SRE_VERIFIER_URL: fixture.url });
    assert.equal(bare.code, 0, bare.stderr);
    assert.deepEqual(fixture.requests.map((item) => item.url), ["/v1/lookup-kb"]);
    const middle = await cli(["triage", "--cite", "--file", "incidents/example-lag.json", "--config", "config/clusters.example.json", "--no-llm", "--outbox", outbox], { KAFKA_SRE_VERIFIER_URL: fixture.url });
    assert.equal(middle.code, 0, middle.stderr);
  } finally {
    await fixture.close();
  }
});
