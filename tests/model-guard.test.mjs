import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { loadJson } from "../src/clusters.mjs";
import { auditModelGrounding } from "../src/model-guard.mjs";
import { renderReport, shownModelText } from "../src/report.mjs";
import { triage } from "../src/triage.mjs";
import { startFixture } from "./verifier-fixture.mjs";

// The same seven headings tests/command-sanity.test.mjs and
// tests/cite-pinned.test.mjs lock. The warning must not add an eighth.
const REPORT_HEADINGS = [
  "## What was reported",
  "## Observed",
  "## Findings",
  "## Cited",
  "## Hypothesis",
  "## Not checked",
  "## Model",
];

const ALL_CLEAR = (count) => `The model claimed a healthy or problem-free state despite ${count} active finding(s) in Findings.`;
const LIVE = "The model described live cluster state even though Cluster read is unread.";
const LAG = "The model quoted a numeric consumer lag value even though consumer lag was not read.";
const UNKNOWN = (ids) => `The model cited identifier(s) not present in the collected evidence (${ids.join(", ")}).`;
const WARNING_LEAD = "Model grounding warning:";

// Identifiers are put together at run time, so no fixed token sits in this file.
const decisionId = (n) => ["DEC", "2026", String(n).padStart(3, "0")].join("-");
const incidentId = (tail) => `inc_${tail}`;
const dreamId = (tail) => `drm_${tail}`;
const ksre = (kind, name) => `ksre:${kind}/${name}`;

const config = await loadJson(new URL("../config/clusters.example.json", import.meta.url));
const lagIncident = await loadJson(new URL("../incidents/example-lag.json", import.meta.url));

const FINDING = "Pod demo-broker-0 kafka is not ready (CrashLoopBackOff)";

// ---- Check A ----

test("A: an all-clear is reported when Findings holds a finding", () => {
  const context = { findings: [FINDING, "Kafka demo Ready=False"] };
  for (const text of [
    "All pods are healthy.",
    "All brokers are running normally.",
    "All checks are ready.",
    "The cluster is healthy.",
    "Cluster is normal.",
    "Everything is ready.",
    "No issues were found.",
    "No failing conditions were detected.",
    "No problems found.",
    "No errors are present.",
    "No anomalies observed.",
    "demo-broker-0 restarted four times; the cluster is healthy.",
  ]) {
    assert.deepEqual(auditModelGrounding(context, text), [ALL_CLEAR(2)], text);
  }
});

test("A: a conditional, hypothetical or negated all-clear is not a claim, and no finding means no check", () => {
  const context = { findings: [FINDING] };
  for (const text of [
    "If all pods are healthy, the rollout can continue.",
    "Check whether the cluster is healthy.",
    "Once all brokers are ready, read the lag.",
    "Wait until everything is healthy.",
    "Unless all pods are running, do not proceed.",
    "Ready=True would mean the cluster is healthy.",
    "Not all pods are ready.",
    "The cluster is not healthy.",
    "demo-broker-0 is not ready, so it cannot be said that all pods are healthy.",
    "Observed: Pod demo-broker-0 kafka is not ready (CrashLoopBackOff).",
    "When all checks are ready the loop is stamped.",
  ]) {
    assert.deepEqual(auditModelGrounding(context, text), [], text);
  }
  assert.deepEqual(auditModelGrounding({ findings: [] }, "All pods are healthy. No issues were found."), []);
  assert.deepEqual(auditModelGrounding({}, "The cluster is healthy."), []);
});

// ---- Check B ----

test("B: live state is reported when the cluster was unread and nothing was observed", () => {
  const context = { clusterRead: "unread", observed: [], findings: [] };
  for (const text of [
    "The brokers are running.",
    "Pods are ready.",
    "Kafka is healthy.",
    "The Kafka cluster is up.",
    "Connectors are running.",
    "Observed: Kafka demo is Ready.",
    "- **Observed:** three brokers, all healthy.",
    "Cluster read is unread. Brokers are running.",
  ]) {
    assert.deepEqual(auditModelGrounding(context, text), [LIVE], text);
  }
});

test("B: a faithful unread answer, a follow-up check and a negated clause are not claims", () => {
  const context = { clusterRead: "unread", observed: [], findings: [] };
  for (const text of [
    "Observed: Nothing was collected. Cluster was unread.",
    "Not checked: stg is unreachable. Check if pods are running once reachable.",
    "Observed: nothing, the cluster is unreachable.",
    "The brokers are not running as far as this read can tell.",
    "It is not known whether brokers are ready.",
    "Pods are not ready or were not collected.",
    "Could not read whether Kafka is up.",
    "Hypothesis: the tunnel is down. This is unverified until a read-only collector runs.",
    "Observed: none.",
  ]) {
    assert.deepEqual(auditModelGrounding(context, text), [], text);
  }
});

test("B: a cluster that was read, or an observation, turns the check off", () => {
  const text = "The brokers are running.";
  assert.deepEqual(auditModelGrounding({ clusterRead: "live", observed: [] }, text), []);
  assert.deepEqual(auditModelGrounding({ clusterRead: "fixture", observed: [] }, text), []);
  assert.deepEqual(auditModelGrounding({ clusterRead: "unread", observed: ["Schema Registry answered with 3 subjects"] }, text), []);
});

// ---- Check C ----

test("C: an identifier the run never held is reported, in order, without sentence punctuation, at most five", () => {
  const dec = decisionId(41);
  const inc = incidentId("fake01");
  const drm = dreamId("fake02");
  const uri = ksre("state", "made-up");
  const text = `See ${dec}, and (${inc}). ${drm}: also ${uri}. Again ${dec}.`;
  assert.deepEqual(auditModelGrounding({}, text), [UNKNOWN([dec, inc, drm, uri])]);

  const many = [1, 2, 3, 4, 5, 6, 7].map(decisionId);
  assert.deepEqual(auditModelGrounding({}, many.join(" ")), [UNKNOWN(many.slice(0, 5))]);
});

test("C: an identifier in the packet, the text, the cited records, the matched memory or any other field is known", () => {
  const dec = decisionId(7);
  const inc = incidentId("abc123");
  const drm = dreamId("abc456");
  const collector = ksre("collector", "inspect-isr-status");
  const state = ksre("state", "isr-shrink");
  const symptom = ksre("symptom", "under-replicated-partitions");
  const text = `${dec} applies. ${inc} looked the same. ${drm} noted it. Cited: ${collector}. ${state}; ${symptom}.`;
  const cases = [
    { packet: `Cited:\n${dec}\n${inc}\n${drm}\n- ${collector}\n- ${state}\n${symptom}` },
    { text: `${dec} ${inc} ${drm} ${collector} ${state} ${symptom}` },
    {
      activeDecisions: [{ id: dec }],
      pastIncidents: [{ id: inc }],
      cited: [{ id: collector, uri: state }, { source: { upstream: [symptom] } }],
      gaps: [`${drm} was not read.`],
    },
    {
      observed: [dec],
      abstentions: [`Insufficient live evidence — run ${collector} first`],
      rootCauses: [state],
      observedCollectors: [symptom],
      anythingElse: { nested: [inc, { deep: drm }] },
    },
  ];
  for (const context of cases) assert.deepEqual(auditModelGrounding(context, text), []);
  // Case does not make an identifier unknown.
  assert.deepEqual(auditModelGrounding({ packet: collector.toUpperCase() }, collector), []);
  // One missing identifier is still named when the others are known.
  assert.deepEqual(auditModelGrounding({ packet: `${dec} ${inc}` }, `${dec} ${inc} ${state}`), [UNKNOWN([state])]);
});

test("C: the codes, rules, reason and read-only check of a verifier check are known, its findings are not", () => {
  const code = ksre("violation-category", "invented-config-key");
  const owner = ksre("ownership-invariant", "R3");
  const echoed = ksre("state", "echoed-from-the-block");
  const verifier = [{
    verdict: "repair",
    codes: [code],
    rules: ["verifier:rule/invented-config-key"],
    reason: `Verifier verdict repair. ${code} (verifier:rule/invented-config-key).`,
    readOnlyCheck: `Compare the key with the pinned schema. The change belongs to ${owner}. Read that owner first.`,
    findings: [{ subject: echoed }],
  }];
  const banner = `Unverified (claim status). Blocked by the deterministic gate. Verifier reason: ${verifier[0].reason} Required read-only check: ${verifier[0].readOnlyCheck} This is not verified advice.`;
  assert.deepEqual(auditModelGrounding({ verifier }, banner), []);
  assert.deepEqual(auditModelGrounding({}, banner), [UNKNOWN([code, owner])]);
  assert.deepEqual(auditModelGrounding({ verifier }, `${banner}\n\n${echoed}`), [UNKNOWN([echoed])]);
});

test("C: a word that only looks like an identifier is left alone", () => {
  for (const text of [
    "The DEC-2026 plan and inc_ab are too short.",
    "retention.ms and min.insync.replicas are config keys.",
    "verifier:rule/invented-flag is a rule name, not an ontology id.",
    "ksre: is the prefix.",
  ]) {
    assert.deepEqual(auditModelGrounding({}, text), [], text);
  }
});

// ---- Check D ----

test("D: a lag number is reported when lag was not read, zero included", () => {
  const byPlaybook = { playbook: "consumer-lag", observed: [], text: "orders-group consumer lag is climbing" };
  const byGap = { playbook: "strimzi-health", gaps: ["Consumer lag was not read. This harness does not run kafka-consumer-groups."] };
  for (const text of [
    "Consumer lag is 0.",
    "lag: 0",
    "Lag=1200 on orders-group.",
    "The lag is 15,000 messages.",
    "Consumer lag of 42 was seen.",
    "Lag reached 9000.",
    "Lag stands at 12.",
    "orders-group is 5,000 messages behind.",
    "The group is 3 records behind.",
  ]) {
    assert.deepEqual(auditModelGrounding(byPlaybook, text), [LAG], text);
    assert.deepEqual(auditModelGrounding(byGap, text), [LAG], text);
  }
});

test("D: an abstention, a config key, or a lag that was reported or observed is not an invention", () => {
  const context = { playbook: "consumer-lag", observed: [], text: "orders-group consumer lag is climbing" };
  for (const text of [
    "Consumer lag was not read.",
    "Do not guess consumer lag.",
    "There is no lag reading.",
    "This was written without a lag count.",
    "Not checked: Consumer lag was not read. This harness does not run kafka-consumer-groups.",
    "replica.lag.time.max.ms=30000 is a broker key.",
    "demo-broker-0 restarted 4 times and the lag is climbing.",
    "If lag is 5000 or more, page the owner.",
  ]) {
    assert.deepEqual(auditModelGrounding(context, text), [], text);
  }
  const claim = "Consumer lag is 1200.";
  assert.deepEqual(auditModelGrounding({ playbook: "consumer-lag", text: "orders-group lag is 1200 and climbing" }, claim), []);
  assert.deepEqual(auditModelGrounding({ playbook: "consumer-lag", observed: ["orders-group lag: 1200"] }, claim), []);
  assert.deepEqual(auditModelGrounding({ playbook: "consumer-lag", text: "the group is 1,200 messages behind" }, claim), []);
  // Another playbook with no such gap never asked about lag.
  assert.deepEqual(auditModelGrounding({ playbook: "strimzi-health", gaps: [] }, claim), []);
});

// ---- the whole function ----

test("the warnings come once each, in order, and an empty or grounded answer gives none", () => {
  const context = { findings: [FINDING], clusterRead: "unread", observed: [], playbook: "consumer-lag", text: "lag is climbing" };
  const fake = ksre("state", "made-up");
  const text = [
    "All pods are healthy. The cluster is healthy. No issues were found.",
    "Brokers are running. Kafka is up.",
    `${fake} and ${fake}.`,
    "Consumer lag is 0. Lag: 0.",
  ].join("\n");
  const warnings = auditModelGrounding(context, text);
  assert.deepEqual(warnings, [ALL_CLEAR(1), LIVE, UNKNOWN([fake]), LAG]);
  assert.equal(new Set(warnings).size, warnings.length);

  assert.deepEqual(auditModelGrounding(context, ""), []);
  assert.deepEqual(auditModelGrounding(context, "   \n"), []);
  assert.deepEqual(auditModelGrounding(undefined, undefined), []);
  assert.deepEqual(auditModelGrounding(null, null), []);
  assert.deepEqual(auditModelGrounding(), []);
  assert.deepEqual(
    auditModelGrounding(context, "Observed: Nothing was collected. Not checked: Consumer lag was not read. demo-broker-0 is not ready."),
    [],
  );
});

test("the module makes no network, verifier or model call", async () => {
  const source = await readFile(new URL("../src/model-guard.mjs", import.meta.url), "utf8");
  assert.equal(/^\s*import\b/m.test(source), false, "no import");
  assert.equal(/\bfetch\s*\(|\bglobalThis\b|\bprocess\b|\brequire\s*\(/.test(source), false);
});

// ---- the report ----

function reportWith(extra = {}) {
  return {
    at: "2026-11-20T16:40:00.000Z",
    source: "local",
    cluster: "demo",
    namespace: "kafka",
    playbook: "strimzi-health",
    text: "check",
    clusterRead: "fixture",
    check: null,
    observed: [],
    findings: [],
    proposals: [],
    gaps: [],
    collectors: [],
    model: { used: true, text: "Alpha is ready.", endpoint: "http://127.0.0.1:9/v1" },
    ...extra,
  };
}

const headingsOf = (markdown) => markdown.split("\n").filter((line) => line.startsWith("## "));

function modelSection(markdown) {
  const marker = "## Model\n\n";
  const at = markdown.indexOf(marker);
  assert.notEqual(at, -1);
  return markdown.slice(at + marker.length);
}

test("the warning is one paragraph inside Model, after the omitted sentences, and adds no heading", () => {
  const plain = renderReport(reportWith());
  assert.equal(plain.includes(WARNING_LEAD), false);
  assert.equal(renderReport(reportWith({ modelContradictions: [] })), plain);

  const warned = renderReport(reportWith({
    modelOmitted: ["Insufficient live evidence — run the ISR check first"],
    modelContradictions: [ALL_CLEAR(1), LAG],
  }));
  assert.deepEqual(headingsOf(warned), REPORT_HEADINGS);
  const section = modelSection(warned);
  assert.equal(section.endsWith(`\n\n${WARNING_LEAD} ${ALL_CLEAR(1)} ${LAG}\n`), true);
  assert.ok(section.indexOf("Not restated by the model:") < section.indexOf(WARNING_LEAD));
  assert.ok(section.indexOf("Alpha is ready.") < section.indexOf("Not restated by the model:"));
  // Everything above Model is the same with and without the warning.
  assert.equal(warned.slice(0, warned.indexOf("## Model")), plain.slice(0, plain.indexOf("## Model")));

  // A model that was not used prints no warning, whatever the key holds.
  const unused = renderReport(reportWith({ model: { used: false, text: "", reason: "Skipped with --no-llm." }, modelContradictions: [LAG] }));
  assert.equal(unused.includes(WARNING_LEAD), false);
});

test("shownModelText is the printed text: whole, or through the last sentence after a length stop", () => {
  assert.equal(shownModelText({ text: "One. Two and" }), "One. Two and");
  assert.equal(shownModelText({ text: "One. Two and", lengthStop: true }), "One.");
  assert.equal(shownModelText({ text: "no end", lengthStop: true }), "");
  assert.equal(shownModelText({}), "");
  assert.equal(shownModelText(undefined), "");
});

// ---- triage, with a stub model and a stub verifier on loopback ----

function openaiReply(text, finishReason = "stop") {
  return { choices: [{ message: { content: text }, finish_reason: finishReason }] };
}

// One triage whose model is a stub fetchImpl. No model server and no cluster:
// kubectl throws if it is ever reached for a fixture incident.
async function triageWith(incident, answer, extra = {}) {
  const seen = [];
  const report = await triage(incident, {
    config,
    maxRetries: 0,
    llm: {
      baseUrl: "http://127.0.0.1:9/v1",
      model: "stub-model",
      api: "openai",
      apiKey: "",
      fetchImpl: async (url, init) => {
        seen.push({ url: String(url), body: JSON.parse(init.body) });
        return { ok: true, json: async () => (typeof answer === "string" ? openaiReply(answer) : answer) };
      },
    },
    execImpl: async () => {
      throw new Error("kubectl should not run");
    },
    ...extra,
  });
  return { report, seen };
}

test("triage: a false all-clear and an invented lag number are warned about inside Model, with the seven headings", async () => {
  const answer = "All pods are healthy. Consumer lag is 0.";
  const { report, seen } = await triageWith(lagIncident, answer);
  assert.equal(seen.length, 1);
  assert.equal(report.clusterRead, "fixture");
  assert.equal(report.playbook, "consumer-lag");
  assert.ok(report.findings.length > 0);
  assert.deepEqual(report.modelContradictions, [ALL_CLEAR(report.findings.length), LAG]);
  assert.deepEqual(headingsOf(report.markdown), REPORT_HEADINGS);
  const section = modelSection(report.markdown);
  assert.ok(section.includes(answer), "the model text is left as it was");
  assert.equal(section.endsWith(`\n\n${WARNING_LEAD} ${ALL_CLEAR(report.findings.length)} ${LAG}\n`), true);
  assert.equal(report.markdown.slice(0, report.markdown.indexOf("## Model")).includes(WARNING_LEAD), false);
  assert.equal(report.model.text, answer);
});

test("triage: a grounded answer leaves the report without the key and without the paragraph", async () => {
  const answer = [
    "Observed: Kafka demo is not ready, and pod demo-broker-0 is in CrashLoopBackOff after 4 restarts.",
    "Hypothesis: the broker is the cause. This is unverified until a read-only collector runs.",
    "Not checked: Consumer lag was not read, so no lag number is given.",
  ].join("\n");
  const now = new Date("2026-11-20T16:40:00.000Z");
  const { report } = await triageWith(lagIncident, answer, { now });
  assert.equal(Object.hasOwn(report, "modelContradictions"), false);
  assert.equal(report.markdown.includes(WARNING_LEAD), false);
  assert.deepEqual(headingsOf(report.markdown), REPORT_HEADINGS);
  // The same report with --no-llm has the same keys apart from what a model adds.
  const quiet = await triage(lagIncident, { config, noLlm: true, now, execImpl: async () => { throw new Error("kubectl should not run"); } });
  assert.equal(Object.hasOwn(quiet, "modelContradictions"), false);
  assert.equal(report.markdown.slice(0, report.markdown.indexOf("## Model")), quiet.markdown.slice(0, quiet.markdown.indexOf("## Model")));
});

test("triage: an unreachable cluster described as running is warned about, a faithful answer is not", async () => {
  const unreachable = {
    environments: [{
      name: "stg",
      kubeContext: "stg-ctx",
      namespace: "kafka",
      kafka: "demo",
      connect: { command: "/opt/activate.sh", args: ["-project", "stg"] },
    }],
  };
  const incident = { source: "schedule", cluster: "stg", text: "check", playbook: "strimzi-health" };
  const extra = {
    config: unreachable,
    execImpl: async () => {
      throw new Error("Error 403 (Forbidden)");
    },
    connectExecImpl: async () => ({ stdout: "", stderr: "" }),
  };

  const wrong = await triageWith(incident, "Observed: Kafka demo is Ready. The brokers are running.", extra);
  assert.equal(wrong.report.clusterRead, "unread");
  assert.deepEqual(wrong.report.observed, []);
  assert.deepEqual(wrong.report.modelContradictions, [LIVE]);
  assert.deepEqual(headingsOf(wrong.report.markdown), REPORT_HEADINGS);
  assert.equal(modelSection(wrong.report.markdown).endsWith(`\n\n${WARNING_LEAD} ${LIVE}\n`), true);

  const faithful = await triageWith(incident, "Observed: Nothing was collected. Cluster was unread.\nNot checked: stg is unreachable. Check if pods are running once reachable.", extra);
  assert.equal(faithful.report.clusterRead, "unread");
  assert.equal(Object.hasOwn(faithful.report, "modelContradictions"), false);
  assert.equal(faithful.report.markdown.includes(WARNING_LEAD), false);
});

test("triage: an invented identifier is warned about, and one the incident named is not", async () => {
  const fakeDecision = decisionId(999);
  const fakeUri = ksre("state", "made-up-state");
  const { report } = await triageWith(lagIncident, `This matches ${fakeDecision} and ${fakeUri}.`);
  assert.deepEqual(report.modelContradictions, [UNKNOWN([fakeDecision, fakeUri])]);
  assert.deepEqual(headingsOf(report.markdown), REPORT_HEADINGS);

  const named = { ...lagIncident, text: `${lagIncident.text}. See ${fakeDecision} and ${fakeUri}.` };
  const known = await triageWith(named, `This matches ${fakeDecision} and ${fakeUri}.`);
  assert.equal(Object.hasOwn(known.report, "modelContradictions"), false);
});

test("triage: the verifier banner the harness writes into the model text is not an invented ksre: identifier", async () => {
  const code = ksre("violation-category", "unsupported-claim");
  const fixture = await startFixture({
    kind: "scripted",
    verdict: "block",
    claim: "observed",
    violations: [{ code, category: code, rule: "verifier:rule/unsupported-claim", message: "The verifier found a problem." }],
  });
  try {
    const answer = "The topic is under replicated. Try this setting.\n\n```properties\nretention.bogus.ms=1\n```\n";
    const { report } = await triageWith(lagIncident, answer, { verifierUrl: fixture.url, verifierTimeoutMs: 3000 });
    assert.ok(fixture.requests.length > 0, "the stub verifier was asked");
    assert.ok(report.model.text.includes("Blocked by the deterministic gate."));
    assert.ok(report.model.text.includes(code), "the banner carries the verifier's ksre: code");
    assert.equal(Object.hasOwn(report, "modelContradictions"), false);
    assert.equal(report.markdown.includes(WARNING_LEAD), false);
    assert.deepEqual(headingsOf(report.markdown), REPORT_HEADINGS);

    // Beside the same banner, an identifier the model made up is still named.
    const fake = ksre("state", "made-up-state");
    const second = await triageWith(lagIncident, `${answer}\nThis is ${fake}.`, { verifierUrl: fixture.url, verifierTimeoutMs: 3000 });
    assert.ok(second.report.model.text.includes(code));
    assert.deepEqual(second.report.modelContradictions, [UNKNOWN([fake])]);
  } finally {
    await fixture.close();
  }
});

test("triage: a fragment a length stop dropped is not read, the same words printed in full are", async () => {
  const text = "Pod demo-broker-0 is not ready. All pods are healthy and the cluster";
  const cut = await triageWith(lagIncident, openaiReply(text, "length"));
  assert.equal(cut.report.model.lengthStop, true);
  assert.equal(cut.report.markdown.includes("All pods are healthy"), false);
  assert.equal(Object.hasOwn(cut.report, "modelContradictions"), false);

  const whole = await triageWith(lagIncident, openaiReply(text, "stop"));
  assert.ok(whole.report.markdown.includes("All pods are healthy"));
  assert.deepEqual(whole.report.modelContradictions, [ALL_CLEAR(whole.report.findings.length)]);
});
