import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, readdir, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { loadJson } from "../src/clusters.mjs";
import {
  abstention,
  abstentionLine,
  citedLine,
  citedRecords,
  missingPreconditions,
  planChecks,
  preconditions,
} from "../src/evidence.mjs";
import { buildQuery, collectEvidence } from "../src/evidence-lookup.mjs";
import { DEFAULT_SYSTEM_PROMPT, EVIDENCE_CONTRACT, TRIAGE_SYSTEM_PROMPT } from "../src/llm.mjs";
import { appendFlag, curateFlags } from "../src/memory.mjs";
import { FRIENDLY_STYLE } from "../src/style.mjs";
import { renderReport } from "../src/report.mjs";
import { triage } from "../src/triage.mjs";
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
  assert.equal(line, `Insufficient live evidence ${DASH} run a read-only check of "Only on KRaft" first.`);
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
    assert.match(section(report.markdown, "Not checked"), /No knowledge-base record matched\./);
    assert.deepEqual(report.rootCauses, ["ksre:state/cause-a", "ksre:state/cause-b"]);
  } finally {
    await fixture.close();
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
    assert.match(section((await runCite({}, missed)).markdown, "Not checked"), /^- .*\n- No knowledge-base record matched\.$/m);
    assert.match(section((await runCite({}, unloaded)).markdown, "Not checked"), /- No knowledge base is loaded in the verifier\./);
  } finally {
    await missed.close();
    await unloaded.close();
  }
});

test("an absolute source path from the verifier never reaches the report", async () => {
  const fixture = await startFixture({ kind: "pass", details: lookupDetails([overlayRecord({ source: { path: "/Users/someone/runbooks/x.md", lines: [1, 2], upstream: [] } })]) });
  try {
    const report = await runCite({}, fixture);
    assert.equal(report.markdown.includes("/Users/someone"), false);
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

function fakeModel() {
  const bodies = [];
  const fetchImpl = async (_url, init) => {
    bodies.push(String(init.body));
    return { ok: true, status: 200, async json() { return { choices: [{ message: { content: "Observed: demo-broker-0 is not ready." } }] }; } };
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

async function cli(args, env = {}) {
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-ev-"));
  return new Promise((resolve) => {
    const child = spawn(process.execPath, ["src/cli.mjs", ...args, "--memory", memory, "--lock", path.join(memory, "loop.lock")], { cwd: root, env: { ...process.env, ...env } });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("close", (code) => resolve({ code, stdout, stderr }));
  });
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

test("the default prompt has no contract, and the triage prompt carries it before the style", () => {
  assert.equal(DEFAULT_SYSTEM_PROMPT.includes("Insufficient live evidence"), false);
  for (const label of ["Observed", "Cited", "Hypothesis", "Not checked"]) assert.match(TRIAGE_SYSTEM_PROMPT, new RegExp(`${label}`));
  assert.match(TRIAGE_SYSTEM_PROMPT, /Insufficient live evidence — run <check> first/);
  assert.equal(TRIAGE_SYSTEM_PROMPT.includes(EVIDENCE_CONTRACT), true);
  assert.equal(TRIAGE_SYSTEM_PROMPT.startsWith("You are a Kafka SRE note taker. Restate only the observations you are given."), true);
  assert.equal(TRIAGE_SYSTEM_PROMPT.indexOf(EVIDENCE_CONTRACT) < TRIAGE_SYSTEM_PROMPT.indexOf("friendly, steady colleague"), true);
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
