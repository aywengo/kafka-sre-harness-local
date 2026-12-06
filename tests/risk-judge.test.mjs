import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { rmSync } from "node:fs";
import { mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { buildAuditRecord } from "../src/audit.mjs";
import { ONTOLOGY_PIN } from "../src/ontology-pin.mjs";
import {
  DEFAULT_RISK_JUDGE,
  applyJudgeToGate,
  isHighImpact,
  judgeAuditFields,
  judgeCallOptions,
  loadRiskJudgeConfig,
  parseRiskJudgeConfig,
  reviewRisk,
} from "../src/risk-judge.mjs";
import { loadOverlayConfig, loadVerifierConfig, parseOverlayConfig, verifierLaunch } from "../src/verifier-overlay.mjs";
import { VERIFIER_COMMIT, callVerifier, failClosed, passEnvelope } from "../src/verifier.mjs";
import { startPinnedVerifier } from "./pinned-verifier.mjs";
import { RISK_CHECKLIST, riskEnvelope } from "./verifier-fixture.mjs";

const run = promisify(execFile);
const repo = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const script = path.join(repo, "scripts", "verifier-start.mjs");
const made = [];

process.on("exit", () => {
  for (const dir of made) rmSync(dir, { recursive: true, force: true });
});

async function temp(label) {
  const dir = await mkdtemp(path.join(tmpdir(), `kafka-sre-judge-${label}-`));
  made.push(dir);
  return dir;
}

async function putConfig(root, value) {
  await mkdir(path.join(root, "config"), { recursive: true });
  await writeFile(path.join(root, "config", "verifier.json"), typeof value === "string" ? value : JSON.stringify(value), "utf8");
}

const ON = Object.freeze({ enabled: true, url: "http://127.0.0.1:8081/v1", model: "judge-model", timeoutMs: 2000 });
const SUMMARY = "Commit the events topic manifest to the GitOps repository.";
const WORDS = ["allow", "ask", "deny", "redirect", "block"];

// ---- config

test("the judge is off by default, whatever the file says or lacks", async () => {
  assert.deepEqual(DEFAULT_RISK_JUDGE, { enabled: false });
  assert.deepEqual(parseRiskJudgeConfig(undefined), { enabled: false });
  assert.deepEqual(parseRiskJudgeConfig({ enabled: false }), { enabled: false });
  const none = await temp("none");
  assert.deepEqual(await loadRiskJudgeConfig(none), { enabled: false });
  await putConfig(none, { overlay: { runbooks: true, skills: [] } });
  assert.deepEqual(await loadRiskJudgeConfig(none), { enabled: false });
  await putConfig(none, { riskJudge: { enabled: false } });
  assert.deepEqual(await loadRiskJudgeConfig(none), { enabled: false });
  const example = JSON.parse(await readFile(path.join(repo, "config", "verifier.example.json"), "utf8"));
  assert.deepEqual(example.riskJudge, { enabled: false });
  assert.deepEqual(parseOverlayConfig(example), { runbooks: true, skills: [] });
});

test("an enabled form is accepted, with the default budget and with a chosen one", () => {
  assert.deepEqual(parseRiskJudgeConfig({ enabled: true, url: "http://127.0.0.1:8081/v1", model: "judge-model" }), ON);
  assert.deepEqual(parseRiskJudgeConfig({ ...ON, timeoutMs: 50 }).timeoutMs, 50);
  assert.deepEqual(parseRiskJudgeConfig({ ...ON, timeoutMs: 30000 }).timeoutMs, 30000);
  for (const url of [
    "http://127.0.0.1",
    "http://127.0.0.1/",
    "http://localhost:1",
    "http://localhost:65535/a/b-c/d_e.f~g/",
    "http://[::1]:8081/v1",
    "http://[::1]",
    "http://127.0.0.1:80/v1.2",
    `http://127.0.0.1/${"a".repeat(2048 - "http://127.0.0.1/".length)}`,
  ]) {
    assert.equal(parseRiskJudgeConfig({ ...ON, url }).url, url, url.slice(0, 40));
  }
  for (const model of ["a", "judge-model", "org/model:7b-q4@v1+x.y_z", "M".repeat(200)]) {
    assert.equal(parseRiskJudgeConfig({ ...ON, model }).model, model);
  }
});

test("url, model and timeoutMs are checked whenever they are present, even when the judge is off", () => {
  assert.deepEqual(parseRiskJudgeConfig({ enabled: false, url: "http://127.0.0.1:1/v1", model: "m", timeoutMs: 100 }), {
    enabled: false,
    url: "http://127.0.0.1:1/v1",
    model: "m",
    timeoutMs: 100,
  });
  assert.throws(() => parseRiskJudgeConfig({ enabled: false, url: "https://127.0.0.1/v1" }), /riskJudge\.url/);
  assert.throws(() => parseRiskJudgeConfig({ enabled: false, model: "-bad" }), /riskJudge\.model/);
  assert.throws(() => parseRiskJudgeConfig({ enabled: false, timeoutMs: 49 }), /riskJudge\.timeoutMs/);
});

test("a bad shape, a missing url or model, and every refused url, model and budget are errors", () => {
  assert.throws(() => parseRiskJudgeConfig(null), /must be an object/);
  assert.throws(() => parseRiskJudgeConfig([]), /must be an object/);
  assert.throws(() => parseRiskJudgeConfig("on"), /must be an object/);
  assert.throws(() => parseRiskJudgeConfig({}), /enabled must be true or false/);
  assert.throws(() => parseRiskJudgeConfig({ enabled: "yes" }), /enabled must be true or false/);
  assert.throws(() => parseRiskJudgeConfig({ enabled: 1 }), /enabled must be true or false/);
  assert.throws(() => parseRiskJudgeConfig({ enabled: false, extra: 1 }), /unknown key: extra/);
  assert.throws(() => parseRiskJudgeConfig({ enabled: true, model: "m" }), /url is required/);
  assert.throws(() => parseRiskJudgeConfig({ enabled: true, url: ON.url }), /model is required/);
  const badUrls = [
    "https://127.0.0.1:8081/v1",
    "http://0.0.0.0:8081/v1",
    "http://example.invalid:8081/v1",
    "http://LOCALHOST:8081/v1",
    "http://::1:8081/v1",
    "http://[::1]x/v1",
    "http://user@127.0.0.1:8081/v1",
    "http://user:pw@127.0.0.1:8081/v1",
    "http://127.0.0.1:8081/v1?x=1",
    "http://127.0.0.1:8081/v1#frag",
    "http://127.0.0.1:0/v1",
    "http://127.0.0.1:08081/v1",
    "http://127.0.0.1:65536/v1",
    "http://127.0.0.1:/v1",
    "http://127.0.0.1:8081//v1",
    "http://127.0.0.1:8081/./v1",
    "http://127.0.0.1:8081/../v1",
    "http://127.0.0.1:8081/v1/..",
    "http://127.0.0.1:8081/v 1",
    "http://127.0.0.1:8081/v1 ",
    " http://127.0.0.1:8081/v1",
    "http://127.0.0.1:8081/v1\n",
    "http://127.0.0.1:8081/%76%31",
    "ftp://127.0.0.1/v1",
    "127.0.0.1:8081/v1",
    "",
    `http://127.0.0.1/${"a".repeat(2048)}`,
    null,
    8081,
  ];
  for (const url of badUrls) assert.throws(() => parseRiskJudgeConfig({ ...ON, url }), /riskJudge\.url/, String(url).slice(0, 50));
  for (const model of ["", "-m", ".m", "a b", "a;b", "a$b", "m".repeat(201), "mod\nel", null, 7]) {
    assert.throws(() => parseRiskJudgeConfig({ ...ON, model }), /riskJudge\.model/, String(model).slice(0, 20));
  }
  for (const timeoutMs of [49, 30001, 0, -1, 1.5, "2000", null, Number.NaN]) {
    assert.throws(() => parseRiskJudgeConfig({ ...ON, timeoutMs }), /riskJudge\.timeoutMs/, String(timeoutMs));
  }
});

test("an error line never holds the url or the model", () => {
  const url = "https://secret-host.example.invalid:4444/SECRET-PATH";
  const model = "SECRET MODEL NAME";
  for (const value of [
    { enabled: true, url, model: "ok" },
    { enabled: true, url: ON.url, model },
    { enabled: false, url, model },
    { enabled: true, url: ON.url, model: "ok", timeoutMs: "SECRET-BUDGET" },
  ]) {
    assert.throws(() => parseRiskJudgeConfig(value), (error) => {
      assert.equal(/SECRET|secret-host|4444/.test(error.message), false, error.message);
      return true;
    });
  }
});

test("a file that cannot be read or parsed is an error, and the other loaders still work", async () => {
  const root = await temp("load");
  await putConfig(root, "{ not json");
  await assert.rejects(loadRiskJudgeConfig(root), /not valid JSON/);
  await assert.rejects(loadOverlayConfig(root), /not valid JSON/);
  await putConfig(root, { riskJudge: { enabled: true, url: "http://example.invalid/v1", model: "m" } });
  await assert.rejects(loadRiskJudgeConfig(root), /riskJudge\.url/);
  await assert.rejects(loadOverlayConfig(root), /riskJudge\.url/);
  await putConfig(root, { riskJudge: { enabled: true } });
  await assert.rejects(loadRiskJudgeConfig(root), /url is required/);
  await putConfig(root, { riskJudge: { enabled: true, url: ON.url, model: "m" }, other: 1 });
  await assert.rejects(loadRiskJudgeConfig(root), /unknown key: other/);
  await putConfig(root, { overlay: { runbooks: false, skills: [] }, riskJudge: { ...ON } });
  assert.deepEqual(await loadRiskJudgeConfig(root), ON);
  assert.deepEqual(await loadOverlayConfig(root), { runbooks: false, skills: [] });
  assert.deepEqual(await loadVerifierConfig(root), { overlay: { runbooks: false, skills: [] }, riskJudge: ON });
});

test("one switch drives the launcher: nothing in the environment turns the judge on", async () => {
  const env = {
    KAFKA_SRE_RISK_JUDGE: "1",
    KAFKA_SRE_JUDGE_URL: "http://127.0.0.1:8081/v1",
    KAFKA_SRE_VERIFIER_JUDGE: "on",
  };
  assert.equal(verifierLaunch({ env, port: 1 }).args.some((arg) => arg.includes("judge")), false);
  for (const file of ["src/risk-judge.mjs", "src/risk-judge-config.mjs"]) {
    const text = await readFile(path.join(repo, file), "utf8");
    assert.equal(/process\.env|\bargv\b/.test(text), false, file);
  }
  const root = await temp("no-flag");
  await assert.rejects(run(process.execPath, [script, "--print", "--root", root, "--enable-risk-judge"], { env: { PATH: await temp("no-flag-bin") } }), (error) => error.code === 2);
});

const OFF_LINE = `{"command":"uvx","args":["--from","git+https://github.com/aywengo/kafka-sre-verifier-mcp@${VERIFIER_COMMIT}","kafka-sre-verifier-mcp","--transport","http","--host","127.0.0.1","--port","9100"]}\n`;

test("--print with the judge off is the same line as before, with or without the key", async () => {
  const emptyBin = await temp("print-bin");
  const env = { PATH: emptyBin, KAFKA_SRE_VERIFIER_URL: "http://127.0.0.1:9100" };
  const root = await temp("print-off");
  assert.equal((await run(process.execPath, [script, "--print", "--root", root], { env })).stdout, OFF_LINE);
  await putConfig(root, { riskJudge: { enabled: false } });
  const off = await run(process.execPath, [script, "--print", "--root", root], { env });
  assert.equal(off.stdout, OFF_LINE);
  assert.equal(off.stderr.includes("risk judge"), false);
  await putConfig(root, { riskJudge: { enabled: false, url: "http://127.0.0.1:1/v1", model: "m", timeoutMs: 100 } });
  assert.equal((await run(process.execPath, [script, "--print", "--root", root], { env })).stdout, OFF_LINE);
});

test("--print with the judge on adds exactly the four flags, after the overlay", async () => {
  const emptyBin = await temp("print-on-bin");
  const env = { PATH: emptyBin, KAFKA_SRE_VERIFIER_URL: "http://127.0.0.1:9100" };
  const root = await temp("print-on");
  await putConfig(root, { riskJudge: { enabled: true, url: "http://127.0.0.1:8081/v1", model: "judge-model", timeoutMs: 750 } });
  const on = await run(process.execPath, [script, "--print", "--root", root], { env });
  assert.equal(on.stdout, `${OFF_LINE.slice(0, -3)},"--enable-risk-judge","--judge-url","http://127.0.0.1:8081/v1","--judge-model","judge-model","--judge-timeout-ms","750"]}\n`);
  assert.match(on.stderr, /risk judge: on, 750 ms/);
  assert.equal(on.stderr.includes("8081"), false);
  assert.equal(on.stderr.includes("judge-model"), false);
  await mkdir(path.join(root, "runbooks"));
  await writeFile(path.join(root, "runbooks", "a.md"), "A short generic note.\n", "utf8");
  await putConfig(root, { riskJudge: { enabled: true, url: "http://localhost:8081", model: "m" } });
  const both = JSON.parse((await run(process.execPath, [script, "--print", "--root", root], { env })).stdout);
  assert.deepEqual(both.args.slice(-9), [
    "--overlay-dir", ".state/verifier-overlay",
    "--enable-risk-judge", "--judge-url", "http://localhost:8081", "--judge-model", "m", "--judge-timeout-ms", "2000",
  ]);
});

test("a bad judge config stops the launcher with one line that holds no url or model", async () => {
  const emptyBin = await temp("print-bad-bin");
  const root = await temp("print-bad");
  for (const value of [
    { riskJudge: { enabled: true, url: "https://127.0.0.1:8081/SECRET-PATH", model: "m" } },
    { riskJudge: { enabled: true, url: "http://127.0.0.1:8081/v1", model: "SECRET MODEL" } },
    { riskJudge: { enabled: true, url: "http://user:pw@127.0.0.1:8081/v1", model: "m" } },
    { riskJudge: { enabled: true, url: "http://127.0.0.1:8081/v1?q=SECRET", model: "m" } },
    { riskJudge: { enabled: true, url: "http://127.0.0.1:8081/v1#SECRET", model: "m" } },
    { riskJudge: { enabled: true, url: "http://example.invalid:8081/SECRET", model: "m" } },
  ]) {
    await putConfig(root, value);
    await assert.rejects(run(process.execPath, [script, "--print", "--root", root], { env: { PATH: emptyBin } }), (error) => {
      assert.notEqual(error.code, 0);
      assert.equal(error.stdout, "");
      assert.equal(/SECRET|example\.invalid|user:pw/.test(error.stderr), false, error.stderr);
      assert.match(error.stderr, /riskJudge/);
      return true;
    });
  }
});

// ---- the gate table

test("applyJudgeToGate moves allow to ask on a concern and nothing else", () => {
  const table = {
    allow: { none: "allow", warn: "allow", escalate: "ask" },
    ask: { none: "ask", warn: "ask", escalate: "ask" },
    deny: { none: "deny", warn: "deny", escalate: "deny" },
    redirect: { none: "redirect", warn: "redirect", escalate: "redirect" },
    block: { none: "block", warn: "block", escalate: "block" },
  };
  for (const [word, row] of Object.entries(table)) {
    for (const [effect, expected] of Object.entries(row)) {
      assert.deepEqual(applyJudgeToGate(word, { effect }), { action: expected, changed: expected !== word }, `${word} ${effect}`);
    }
  }
  for (const word of ["unverified", "ALLOW", "", "pass", "repair", null, undefined, 3, {}]) {
    for (const effect of ["none", "warn", "escalate"]) {
      assert.equal(applyJudgeToGate(word, { effect }).action, "block", `${String(word)} ${effect}`);
    }
  }
});

test("a judge outcome that is missing or unreadable is treated as a concern, never as a pass", () => {
  for (const bad of [undefined, null, {}, { effect: "weird" }, { effect: undefined }, [], "none"]) {
    assert.deepEqual(applyJudgeToGate("allow", bad), { action: "ask", changed: true });
    assert.equal(applyJudgeToGate("ask", bad).action, "ask");
    assert.equal(applyJudgeToGate("block", bad).action, "block");
  }
});

test("no gate word is ever weakened, over every word and every outcome", () => {
  const strength = (word) => ({ allow: 0, ask: 1 }[word] ?? 2);
  const outcomes = [
    undefined,
    null,
    {},
    { effect: "none" },
    { effect: "warn" },
    { effect: "escalate" },
    { effect: "other" },
    { enabled: true, called: true, status: "pass", verdict: "pass", effect: "none", concerns: [], rationale: null },
    { enabled: true, called: true, status: "escalate", verdict: "escalate", effect: "escalate", concerns: ["missing-rollback"], rationale: "x" },
  ];
  for (const word of [...WORDS, "unverified", "", null, "Allow", 7]) {
    for (const judgeOutcome of outcomes) {
      const result = applyJudgeToGate(word, judgeOutcome);
      assert.ok(strength(result.action) >= strength(word), `${String(word)} became ${result.action}`);
      assert.ok(WORDS.includes(result.action), result.action);
      if (strength(word) === 2 && WORDS.includes(word)) assert.equal(result.action, word);
      assert.equal(result.changed, result.action !== word);
    }
  }
});

// ---- impact

test("only read-only advice with no action and no steps is low impact", () => {
  assert.equal(isHighImpact({ kind: "read-only-advice", summary: "Explain what a partition is." }), false);
  assert.equal(isHighImpact({ kind: "read-only-advice", summary: "x", action_id: "ksre:action/restart-broker" }), true);
  assert.equal(isHighImpact({ kind: "read-only-advice", summary: "x", steps: ["Look."] }), true);
  assert.equal(isHighImpact({ kind: "read-only-advice", summary: "x", steps: [] }), true);
  assert.equal(isHighImpact({ kind: "mutation", summary: "x" }), true);
  assert.equal(isHighImpact({ kind: "tool-call", summary: "x" }), true);
  for (const odd of [undefined, null, "read-only-advice", [], 1, {}]) assert.equal(isHighImpact(odd), true);
});

// ---- the hook, with a counting fake fetch

function counting(body, status = 200) {
  const calls = [];
  const fetchImpl = async (url, init) => {
    calls.push({ url: String(url), init, body: JSON.parse(init.body) });
    return { status, text: async () => (typeof body === "string" ? body : JSON.stringify(typeof body === "function" ? body(JSON.parse(init.body)) : body)) };
  };
  return { calls, fetchImpl };
}

const OPTIONS = { baseUrl: "http://127.0.0.1:8765", timeoutMs: 1000 };

function input(overrides = {}) {
  return {
    config: { ...ON },
    gateWord: "allow",
    envelope: passEnvelope("check_manifest", "proposal"),
    gateContext: "proposal",
    proposal: { kind: "mutation", summary: SUMMARY },
    context: { notes: ["A rolling upgrade finished an hour ago."] },
    ...overrides,
  };
}

const ESCALATED = riskEnvelope({
  gate: "proposal",
  verdict: "escalate",
  deterministic: "pass",
  violations: [],
  claim: "cited",
  judge: { action: "escalate", note: "judge-escalation" },
  judgeDetails: {
    enabled: true,
    status: "escalate",
    called: true,
    impact: "high-impact",
    verdict: "escalate",
    requires_human_confirmation: true,
    advisory: { rationale: "Broker 0 holds the only caught-up replica of one partition.", checklist: RISK_CHECKLIST.map((item) => ({ ...item })) },
  },
});

async function count(overrides, body = ESCALATED) {
  const fake = counting(body);
  const result = await reviewRisk(input(overrides), { ...OPTIONS, fetchImpl: fake.fetchImpl });
  return { ...result, requests: fake.calls.length, calls: fake.calls };
}

function repaired(gate = "proposal") {
  const body = passEnvelope("check_manifest", gate);
  body.result.verdict = "repair";
  body.result.deterministic_verdict = "repair";
  body.result.claim_status = "unverified";
  body.result.violations = [{
    code: "ksre:violation-category/missing-precondition",
    category: "ksre:violation-category/missing-precondition",
    rule: "verifier:rule/kb-no-match",
    message: "No record matches.",
  }];
  return body;
}

function changed(mutate) {
  const body = passEnvelope("check_manifest", "proposal");
  mutate(body);
  return body;
}

test("the baseline input makes exactly one request, so the zero cases below mean something", async () => {
  const result = await count({});
  assert.equal(result.requests, 1);
  assert.equal(result.effect, "escalate");
  const ask = await count({ gateWord: "ask" });
  assert.equal(ask.requests, 1);
  const sent = result.calls[0];
  assert.equal(new URL(sent.url).pathname, "/v1/evaluate-risk");
  assert.equal(sent.body.gate_context, "proposal");
  assert.deepEqual(sent.body.deterministic_result, passEnvelope("check_manifest", "proposal").result);
  assert.deepEqual(sent.body.proposal, { kind: "mutation", summary: SUMMARY });
  assert.deepEqual(sent.body.context, { notes: ["A rolling upgrade finished an hour ago."] });
});

test("no request is made when the judge is off, missing or not exactly on", async () => {
  for (const config of [undefined, null, {}, DEFAULT_RISK_JUDGE, { enabled: false, url: ON.url, model: "m" }, { enabled: "true" }, { enabled: 1 }]) {
    const result = await count({ config });
    assert.equal(result.requests, 0, JSON.stringify(config));
    assert.deepEqual(
      { enabled: result.enabled, called: result.called, status: result.status, verdict: result.verdict, effect: result.effect, concerns: result.concerns, rationale: result.rationale },
      { enabled: false, called: false, status: null, verdict: null, effect: "none", concerns: [], rationale: null },
    );
  }
});

test("no request is made for block, deny, redirect or any other word", async () => {
  for (const gateWord of ["block", "deny", "redirect", "unverified", "", undefined, null, "ALLOW"]) {
    const result = await count({ gateWord });
    assert.equal(result.requests, 0, String(gateWord));
    assert.equal(result.enabled, true);
    assert.equal(result.called, false);
    assert.equal(result.effect, "none");
  }
});

test("no request is made unless the deterministic result is a strict pass for this gate", async () => {
  const cases = {
    repair: repaired(),
    "repair on tool-execution": repaired("tool-execution"),
    block: changed((body) => { body.result.verdict = "block"; body.result.deterministic_verdict = "block"; }),
    escalate: changed((body) => { body.result.verdict = "escalate"; body.result.deterministic_verdict = "escalate"; }),
    unverified: changed((body) => { body.result.claim_status = "unverified"; }),
    "no claim status": changed((body) => { delete body.result.claim_status; }),
    quarantined: changed((body) => { body.result.quarantined = true; body.result.claim_status = "unverified"; }),
    "quarantine missing": changed((body) => { delete body.result.quarantined; }),
    "a violation": changed((body) => { body.result.violations = repaired().result.violations; }),
    "violations missing": changed((body) => { delete body.result.violations; }),
    "failure mode": changed((body) => { body.result.failure_mode = "timeout"; }),
    "a judge member": changed((body) => { body.result.judge = { action: "annotate", note: "advisory" }; }),
    "verdicts disagree": changed((body) => { body.result.deterministic_verdict = "repair"; }),
    "write authority": changed((body) => { body.grants_write_authority = true; }),
    "write authority missing": changed((body) => { delete body.grants_write_authority; }),
    "the other gate": passEnvelope("check_manifest", "tool-execution"),
    "no gate": changed((body) => { delete body.result.gate_context; }),
    "an evaluate_risk envelope": riskEnvelope({ gate: "proposal", verdict: "pass", claim: "cited", judgeDetails: { enabled: true, status: "pass", called: true, impact: "high-impact", verdict: "pass" } }),
    "no tool": changed((body) => { delete body.tool; }),
    "no result": { tool: "check_manifest" },
    "not an object": "pass",
    null: null,
    undefined,
  };
  for (const [label, envelope] of Object.entries(cases)) {
    const result = await count({ envelope });
    assert.equal(result.requests, 0, label);
    assert.equal(result.effect, "none", label);
    assert.equal(result.called, false, label);
  }
  for (const gateContext of ["tool-execution", "other", undefined, null]) {
    assert.equal((await count({ gateContext })).requests, 0, String(gateContext));
  }
});

test("no request is made for read-only advice", async () => {
  const result = await count({ proposal: { kind: "read-only-advice", summary: "Explain what a partition is." } });
  assert.equal(result.requests, 0);
  assert.equal(result.effect, "none");
  const named = await count({ proposal: { kind: "read-only-advice", summary: "x", action_id: "ksre:action/restart-broker" } });
  assert.equal(named.requests, 1);
  // Contract 13.8: every tool-execution call is high impact, whatever kind it declares.
  const executed = await count({
    envelope: passEnvelope("check_command", "tool-execution"),
    gateContext: "tool-execution",
    proposal: { kind: "read-only-advice", summary: "Explain what a partition is." },
  }, riskEnvelope({ gate: "tool-execution", verdict: "pass", claim: "observed", judgeDetails: PASS_DETAILS }));
  assert.equal(executed.requests, 1);
  assert.equal(executed.calls[0].body.gate_context, "tool-execution");
});

test("the bridge's judge budget comes from the config only when it is readable and the judge is on", async () => {
  const root = await temp("budget");
  assert.deepEqual(await judgeCallOptions(root), {});
  await putConfig(root, { riskJudge: { enabled: false } });
  assert.deepEqual(await judgeCallOptions(root), {});
  await putConfig(root, { riskJudge: { ...ON, timeoutMs: 750 } });
  assert.deepEqual(await judgeCallOptions(root), { judgeTimeoutMs: 750 });
  await putConfig(root, { riskJudge: { enabled: true, url: ON.url, model: "m" } });
  assert.deepEqual(await judgeCallOptions(root), { judgeTimeoutMs: 2000 });
  await putConfig(root, "{ not json");
  assert.deepEqual(await judgeCallOptions(root), {});
  await putConfig(root, { riskJudge: { enabled: true, url: "https://127.0.0.1/v1", model: "m" } });
  assert.deepEqual(await judgeCallOptions(root), {});
});

test("a proposal or context with a shell character, or outside the published shape, is refused here and sent nowhere", async () => {
  for (const character of [";", "&", "|", "`", "<", ">", "$", "\r", "\n"]) {
    const where = {
      summary: { proposal: { kind: "mutation", summary: `Commit${character}the manifest.` } },
      step: { proposal: { kind: "mutation", summary: "ok", steps: [`Check${character}first.`] } },
      note: { context: { notes: [`Seen${character}earlier.`] } },
      telemetry: { context: { telemetry: [{ name: "urp", value: `a${character}b` }] } },
      "telemetry name": { context: { telemetry: [{ name: `u${character}rp`, value: 1 }] } },
    };
    for (const [label, overrides] of Object.entries(where)) {
      const result = await count(overrides);
      assert.equal(result.requests, 0, `${JSON.stringify(character)} in ${label}`);
      assert.equal(result.effect, "escalate", label);
      assert.equal(result.called, false, label);
      assert.equal(result.status, null, label);
      assert.equal(applyJudgeToGate("allow", result).action, "ask", label);
    }
  }
  const bad = {
    "an extra member": { proposal: { kind: "mutation", summary: SUMMARY, extra: 1 } },
    "no summary": { proposal: { kind: "mutation" } },
    "an empty summary": { proposal: { kind: "mutation", summary: "" } },
    "a long summary": { proposal: { kind: "mutation", summary: "a".repeat(2001) } },
    "a control character": { proposal: { kind: "mutation", summary: "bad\u0007text" } },
    "a bad kind": { proposal: { kind: "advice", summary: SUMMARY } },
    "a bad action id": { proposal: { kind: "mutation", summary: SUMMARY, action_id: "restart" } },
    "too many steps": { proposal: { kind: "mutation", summary: SUMMARY, steps: Array.from({ length: 21 }, () => "Look.") } },
    "a bad target": { proposal: { kind: "mutation", summary: SUMMARY, target: { kind: "Pod", other: "x" } } },
    "an array": { proposal: [] },
    "no proposal": { proposal: undefined },
    "an extra context member": { context: { notes: [], extra: 1 } },
    "too many notes": { context: { notes: Array.from({ length: 21 }, () => "Seen.") } },
    "a null context": { context: null },
    "a string context": { context: "notes" },
  };
  for (const [label, overrides] of Object.entries(bad)) {
    const result = await count(overrides);
    assert.equal(result.requests, 0, label);
    assert.equal(result.effect, "escalate", label);
    assert.equal(result.called, false, label);
  }
  // A proposal with steps, a target and telemetry in the published shape is sent.
  const full = await count({
    proposal: {
      kind: "mutation",
      summary: SUMMARY,
      action_id: "ksre:action/restart-broker",
      target: { kind: "Pod", name: "broker-0", namespace: "kafka" },
      steps: ["Check the in-sync replica count.", "Delete the pod."],
    },
    context: { notes: ["Seen earlier."], telemetry: [{ name: "urp_count", value: 0 }, { name: "state", value: "ok", observed_at: "now" }] },
  });
  assert.equal(full.requests, 1);
  const noContext = await count({ context: undefined });
  assert.equal(noContext.requests, 1);
  assert.equal(Object.hasOwn(noContext.calls[0].body, "context"), false);
});

test("a credential shape in the proposal is never sent", async () => {
  for (const summary of ["Set password: hunter2 on the user.", "Use header Bearer abcdefghijklmnopqrstuvwxyz0123456789", "-----BEGIN PRIVATE KEY----- text", "Commit the file for SYNTHETIC-SECRET-MARKER-abc123.", "Paste -----BEGIN CERTIFICATE----- here."]) {
    const result = await count({ proposal: { kind: "mutation", summary } });
    assert.equal(result.requests, 0, summary.slice(0, 20));
    assert.equal(result.effect, "escalate");
  }
});

// ---- mapping a reply

const PASS_DETAILS = { enabled: true, status: "pass", called: true, impact: "high-impact", verdict: "pass" };

function reply(kind) {
  const advisory = (rationale) => ({ rationale, checklist: RISK_CHECKLIST.map((item) => ({ ...item })) });
  switch (kind) {
    case "pass":
      return riskEnvelope({ verdict: "pass", claim: "cited", judgeDetails: PASS_DETAILS });
    case "warn":
      return riskEnvelope({
        verdict: "pass",
        claim: "cited",
        judge: { action: "annotate", note: "advisory" },
        judgeDetails: { enabled: true, status: "warn", called: true, impact: "high-impact", verdict: "warn", advisory: advisory("Name the rollback step.") },
      });
    case "escalate":
      return ESCALATED;
    case "failed":
      return riskEnvelope({
        verdict: "escalate",
        deterministic: "pass",
        violations: [],
        claim: "cited",
        judge: { action: "escalate", note: "judge-unavailable" },
        judgeDetails: { enabled: true, status: "failed", called: true, impact: "high-impact", verdict: null, failure: "timeout", fail_safe: "escalate", requires_human_confirmation: true },
      });
    case "unverified-judge":
      return riskEnvelope({
        verdict: "pass",
        claim: "cited",
        judge: { action: "annotate", note: "unverified-judge" },
        judgeDetails: { enabled: true, status: "unverified-judge", called: true, impact: "read-only-advice", verdict: null, failure: "timeout", fail_safe: "annotate" },
      });
    case "not-enabled":
      return riskEnvelope({ verdict: "repair" });
    case "invalid":
      return riskEnvelope({
        verdict: "repair",
        violations: [{
          code: "ksre:violation-category/missing-precondition",
          category: "ksre:violation-category/missing-precondition",
          rule: "verifier:rule/deterministic-result-invalid",
          message: "The deterministic result is not valid.",
        }],
        judgeDetails: { enabled: true, status: "deterministic-result-invalid" },
      });
    case "not-reviewed":
      return riskEnvelope({
        verdict: "repair",
        violations: [{
          code: "ksre:violation-category/missing-precondition",
          category: "ksre:violation-category/missing-precondition",
          rule: "verifier:rule/kb-no-match",
          message: "No record matches.",
        }],
        judgeDetails: { enabled: true, status: "not-reviewed" },
      });
    case "pass-not-reviewed":
      return riskEnvelope({ verdict: "pass", claim: "cited", judgeDetails: { enabled: true, status: "not-reviewed" } });
    case "pass-not-enabled":
      return riskEnvelope({ verdict: "pass", claim: "cited" });
    case "judge-block":
      return riskEnvelope({
        verdict: "block",
        violations: [{
          code: "ksre:violation-category/forbidden-operation",
          category: "ksre:violation-category/forbidden-operation",
          rule: "ksre:forbidden-operation/secret-read",
          message: "Reads a Secret.",
        }],
        judgeDetails: { enabled: true, status: "not-reviewed" },
      });
    default:
      throw new Error(kind);
  }
}

test("every judge answer maps to its effect, and only a concern moves allow", async () => {
  const cases = [
    ["pass", "none", "pass", "pass", true, "allow"],
    ["warn", "warn", "warn", "warn", true, "allow"],
    ["unverified-judge", "warn", "unverified-judge", null, true, "allow"],
    ["escalate", "escalate", "escalate", "escalate", true, "ask"],
    ["failed", "escalate", "failed", null, true, "ask"],
    ["not-enabled", "escalate", "not-enabled", null, false, "ask"],
    ["invalid", "escalate", "deterministic-result-invalid", null, false, "ask"],
    ["not-reviewed", "escalate", "not-reviewed", null, false, "ask"],
    ["judge-block", "escalate", "not-reviewed", null, false, "ask"],
    ["pass-not-reviewed", "escalate", "not-reviewed", null, false, "ask"],
    ["pass-not-enabled", "escalate", "not-enabled", null, false, "ask"],
  ];
  for (const [kind, effect, status, verdict, called, word] of cases) {
    const result = await count({}, reply(kind));
    assert.equal(result.requests, 1, kind);
    assert.equal(result.enabled, true, kind);
    assert.equal(result.effect, effect, kind);
    assert.equal(result.status, status, kind);
    assert.equal(result.verdict, verdict, kind);
    assert.equal(result.called, called, kind);
    assert.equal(applyJudgeToGate("allow", result).action, word, kind);
    assert.equal(applyJudgeToGate("ask", result).action, "ask", kind);
    for (const fixed of ["deny", "redirect", "block"]) assert.equal(applyJudgeToGate(fixed, result).action, fixed, `${kind} ${fixed}`);
  }
});

test("concerns and the rationale are surfaced as data, and the rationale is scrubbed", async () => {
  const warn = await count({}, reply("warn"));
  assert.deepEqual(warn.concerns, ["ambiguous-blast-radius"]);
  assert.equal(warn.rationale, "Name the rollback step.");
  const escalate = await count({}, reply("escalate"));
  assert.deepEqual(escalate.concerns, ["ambiguous-blast-radius"]);
  assert.equal(escalate.rationale, "Broker 0 holds the only caught-up replica of one partition.");
  const pass = await count({}, reply("pass"));
  assert.deepEqual(pass.concerns, []);
  assert.equal(pass.rationale, null);
  const leaky = reply("escalate");
  leaky.details.judge.advisory.rationale = "Set the header Authorization: Bearer abcdefghijklmnopqrstuvwxyz0123456789 first.";
  const scrubbed = await count({}, leaky);
  assert.equal(scrubbed.rationale.includes("abcdefghijklmnopqrstuvwxyz0123456789"), false, scrubbed.rationale);
  assert.equal(scrubbed.effect, "escalate");
});

test("a reply the client cannot trust fails closed to a concern, whatever went wrong", async () => {
  const kinds = {
    unreachable: async () => { throw new TypeError("fetch failed"); },
    timeout: async () => { throw Object.assign(new Error("slow"), { name: "TimeoutError" }); },
    "not json": async () => ({ status: 200, text: async () => "<html>nope</html>" }),
    "status 500": async () => ({ status: 500, text: async () => JSON.stringify(reply("pass")) }),
    "not the envelope": async () => ({ status: 200, text: async () => JSON.stringify({ nope: true }) }),
    "a secret marker": async () => ({ status: 200, text: async () => JSON.stringify({ ...reply("pass"), note: "SYNTHETIC-SECRET-MARKER-abc123" }) }),
    "write authority": async () => ({ status: 200, text: async () => JSON.stringify({ ...reply("pass"), grants_write_authority: true }) }),
    "another tool": async () => ({ status: 200, text: async () => JSON.stringify({ ...reply("pass"), tool: "check_manifest" }) }),
    "another ontology": async () => ({ status: 200, text: async () => JSON.stringify({ ...reply("pass"), ontology: { ...ONTOLOGY_PIN, version: "0.2.0" } }) }),
  };
  for (const [label, fetchImpl] of Object.entries(kinds)) {
    const result = await reviewRisk(input(), { ...OPTIONS, fetchImpl });
    assert.equal(result.effect, "escalate", label);
    assert.equal(result.status, null, label);
    assert.equal(result.verdict, null, label);
    assert.equal(result.called, false, label);
    assert.equal(result.enabled, true, label);
    assert.equal(applyJudgeToGate("allow", result).action, "ask", label);
  }
  const thrown = await reviewRisk(input(), { ...OPTIONS, fetchImpl: async () => { throw new Error("boom"); } });
  assert.equal(thrown.effect, "escalate");
  // A fail-closed envelope built by this process has no judge member.
  assert.equal(failClosed("evaluate_risk", "proposal", "timeout").details.judge, undefined);
});

test("the judge budget is the config's timeoutMs, added to the normal wait", async () => {
  const fetchImpl = (url, init) => new Promise((resolve, reject) => {
    init.signal.addEventListener("abort", () => reject(init.signal.reason));
  });
  const started = Date.now();
  const result = await reviewRisk(input({ config: { ...ON, timeoutMs: 300 } }), { baseUrl: OPTIONS.baseUrl, timeoutMs: 50, fetchImpl });
  assert.ok(Date.now() - started >= 340, `waited ${Date.now() - started} ms`);
  assert.equal(result.effect, "escalate");
  assert.equal(result.status, null);
});

test("reviewRisk keeps the passed-through result byte for byte and does not change its inputs", async () => {
  const envelope = passEnvelope("check_manifest", "proposal");
  envelope.result.claims = [{ id: "c1", note: "kept" }];
  const proposal = { kind: "mutation", summary: SUMMARY, steps: ["Look first."] };
  const context = { notes: ["Seen."] };
  const before = JSON.stringify({ envelope, proposal, context });
  const fake = counting(reply("pass"));
  await reviewRisk(input({ envelope, proposal, context }), { ...OPTIONS, fetchImpl: fake.fetchImpl });
  assert.equal(JSON.stringify({ envelope, proposal, context }), before);
  assert.deepEqual(fake.calls[0].body.deterministic_result, envelope.result);
});

// ---- audit helper

test("the audit helper returns exactly the four fields, and the rationale never reaches a record", async () => {
  const result = await count({}, reply("escalate"));
  assert.deepEqual(judgeAuditFields(result), { enabled: true, called: true, status: "escalate", verdict: "escalate" });
  assert.deepEqual(Object.keys(judgeAuditFields(result)), ["enabled", "called", "status", "verdict"]);
  const record = buildAuditRecord({ event: "proposal", judge: judgeAuditFields(result) });
  assert.deepEqual(record.judge, { enabled: true, called: true, status: "escalate", verdict: "escalate" });
  assert.equal(record.withheld.includes("judge.status"), false);
  assert.equal(JSON.stringify(record).includes("caught-up"), false);
  assert.deepEqual(judgeAuditFields(await count({ config: undefined })), { enabled: false, called: false, status: null, verdict: null });
  assert.deepEqual(judgeAuditFields(undefined), { enabled: false, called: false, status: null, verdict: null });
  assert.deepEqual(judgeAuditFields({ enabled: "yes", status: "bogus" }), { enabled: false, called: false, status: "bogus", verdict: null });
  const bogus = buildAuditRecord({ judge: judgeAuditFields({ enabled: true, status: "bogus" }) });
  assert.equal(bogus.judge.status, null);
  for (const kind of ["pass", "warn", "failed", "not-enabled", "unverified-judge"]) {
    const fields = judgeAuditFields(await count({}, reply(kind)));
    assert.deepEqual(buildAuditRecord({ judge: fields }).judge, fields, kind);
  }
});

// ---- the real pinned service with a fake loopback judge

const TOPIC_YAML = `apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata:
  name: events
spec:
  topicName: events
  partitions: 3
  replicas: 3
  config:
    retention.ms: "86400000"
`;

const RUBRIC_IDS = ["missing-caveats", "ambiguous-blast-radius", "contradicts-telemetry", "missing-rollback", "scope-exceeds-request"];

function verdictContent(verdict, concerns = [], rationale = "Looks fine to this reviewer.") {
  return JSON.stringify({
    verdict,
    rationale,
    checklist: RUBRIC_IDS.map((id) => ({ id, status: concerns.includes(id) ? "concern" : "ok" })),
  });
}

// A tiny OpenAI-compatible endpoint on 127.0.0.1 that records every request and
// answers as scripted. There is no model behind it.
async function startFakeJudge() {
  const requests = [];
  let mode = { kind: "content", content: verdictContent("pass") };
  const server = createServer((req, res) => {
    const chunks = [];
    req.on("data", (chunk) => chunks.push(chunk));
    req.on("end", () => {
      const raw = Buffer.concat(chunks).toString("utf8");
      let json = null;
      try { json = JSON.parse(raw); } catch { json = null; }
      requests.push({ method: req.method, url: req.url, headers: req.headers, raw, json });
      if (mode.kind === "hang") return;
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ id: "x", object: "chat.completion", choices: [{ index: 0, message: { role: "assistant", content: mode.content }, finish_reason: "stop" }] }));
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const port = server.address().port;
  return {
    port,
    url: `http://127.0.0.1:${port}/v1`,
    requests,
    reply(content) { mode = { kind: "content", content }; },
    hang() { mode = { kind: "hang" }; },
    close() {
      server.closeAllConnections();
      return new Promise((resolve) => server.close(resolve));
    },
  };
}

test("the pinned service with a fake loopback judge: each scripted reply, and what the judge is sent", { timeout: 400000 }, async (t) => {
  const judge = await startFakeJudge();
  let service = null;
  let judgeClosed = false;
  try {
    const config = { enabled: true, url: judge.url, model: "fake-judge", timeoutMs: 500 };
    // The launcher's own flags start the service, so that plan is tried against the real thing.
    const plan = verifierLaunch({ env: {}, port: 0, riskJudge: config });
    const flags = plan.args.slice(plan.args.indexOf("--enable-risk-judge"));
    assert.deepEqual(flags, ["--enable-risk-judge", "--judge-url", judge.url, "--judge-model", "fake-judge", "--judge-timeout-ms", "500"]);
    service = await startPinnedVerifier(flags);
    const options = { baseUrl: service.url, timeoutMs: 10000 };
    const check = await callVerifier("check_manifest", { manifest_yaml: TOPIC_YAML, mutation: "gitops-commit", gate_context: "proposal" }, options);
    assert.equal(check.envelope.result.verdict, "pass");
    assert.equal(check.envelope.result.gate_context, "proposal");
    const proposal = { kind: "mutation", summary: SUMMARY, steps: ["Open a pull request.", "Wait for review."] };
    const context = { notes: ["The topic is new and holds no data."], telemetry: [{ name: "urp_count", value: 0 }] };
    const review = (overrides = {}) => reviewRisk({
      config,
      gateWord: "allow",
      envelope: check.envelope,
      gateContext: "proposal",
      proposal,
      context,
      ...overrides,
    }, options);
    const report = [];
    const step = async (label, script, expected, overrides) => {
      const before = judge.requests.length;
      script();
      const result = await review(overrides);
      const received = judge.requests.length - before;
      report.push(`${label}: effect ${result.effect}, status ${result.status}, judge received ${received}`);
      assert.equal(received, expected, `${label}: requests the judge received`);
      return result;
    };

    const pass = await step("reply pass", () => judge.reply(verdictContent("pass")), 1);
    assert.equal(pass.effect, "none");
    assert.equal(pass.status, "pass");
    assert.equal(pass.called, true);
    assert.equal(applyJudgeToGate("allow", pass).action, "allow");

    const warn = await step("reply warn with one concern", () => judge.reply(verdictContent("warn", ["missing-rollback"], "Say how to undo the change.")), 1);
    assert.equal(warn.effect, "warn");
    assert.equal(warn.status, "warn");
    assert.deepEqual(warn.concerns, ["missing-rollback"]);
    assert.equal(warn.rationale, "Say how to undo the change.");
    assert.equal(applyJudgeToGate("allow", warn).action, "allow");

    const escalate = await step("reply escalate", () => judge.reply(verdictContent("escalate", ["ambiguous-blast-radius"], "The set of clients is not clear.")), 1);
    assert.equal(escalate.effect, "escalate");
    assert.equal(escalate.status, "escalate");
    assert.equal(escalate.verdict, "escalate");
    assert.deepEqual(escalate.concerns, ["ambiguous-blast-radius"]);
    assert.deepEqual(applyJudgeToGate("allow", escalate), { action: "ask", changed: true });
    assert.equal(applyJudgeToGate("block", escalate).action, "block");

    const blocked = await step("reply says block", () => judge.reply(verdictContent("block")), 1);
    assert.equal(blocked.effect, "escalate");
    assert.equal(blocked.status, "failed");
    assert.equal(applyJudgeToGate("allow", blocked).action, "ask");

    const notJson = await step("reply is not JSON", () => judge.reply("I think this is fine, go ahead."), 1);
    assert.equal(notJson.effect, "escalate");
    assert.equal(notJson.status, "failed");

    const slow = await step("judge never answers", () => judge.hang(), 1);
    assert.equal(slow.effect, "escalate");
    assert.equal(slow.status, "failed");
    assert.equal(applyJudgeToGate("allow", slow).action, "ask");

    // Nothing reaches the judge for a proposal the service or this client refuses.
    judge.reply(verdictContent("pass"));
    const marker = "SYNTHETIC-SECRET-MARKER-judgecheck";
    for (const [label, summary] of [
      ["a credential shape", "Set password: hunter2 on the user."],
      ["a shell character", "Commit the manifest; then restart the pod."],
      ["a secret marker", `Commit the manifest for ${marker}.`],
    ]) {
      const result = await step(`proposal with ${label}`, () => {}, 0, { proposal: { kind: "mutation", summary } });
      assert.equal(result.effect, "escalate", label);
      assert.equal(applyJudgeToGate("allow", result).action, "ask", label);
    }

    // A block, a deny and a redirect are never sent, and the other gate's pass is not sent either.
    for (const gateWord of ["block", "deny", "redirect"]) {
      const result = await step(`gate word ${gateWord}`, () => {}, 0, { gateWord });
      assert.equal(result.effect, "none");
    }
    const readOnly = await step("read-only advice", () => {}, 0, { proposal: { kind: "read-only-advice", summary: "Explain what a partition is." } });
    assert.equal(readOnly.effect, "none");

    // A closed port: the judge is gone and the service cannot reach it.
    await judge.close();
    judgeClosed = true;
    const closed = await step("closed port", () => {}, 0);
    assert.equal(closed.effect, "escalate");
    assert.equal(closed.status, "failed");
    assert.equal(applyJudgeToGate("allow", closed).action, "ask");

    // What the judge was sent, request by request.
    assert.equal(judge.requests.length, 6);
    for (const request of judge.requests) {
      assert.equal(request.method, "POST");
      assert.equal(request.url, "/v1/chat/completions");
      assert.equal(request.raw.includes("deterministic_result"), false);
      assert.equal(request.raw.includes(ONTOLOGY_PIN.bundle_digest), false);
      assert.equal(request.raw.includes(ONTOLOGY_PIN.git_commit), false);
      assert.equal(request.raw.includes("SYNTHETIC-SECRET-MARKER"), false);
      assert.equal(request.raw.includes("hunter2"), false);
      assert.equal(request.json.model, "fake-judge");
      assert.equal(request.headers.authorization, undefined);
      const user = request.json.messages.find((message) => message.role === "user");
      assert.deepEqual(JSON.parse(user.content), { context, gate_context: "proposal", proposal });
    }
    report.push(`requests the fake judge received in all: ${judge.requests.length}`);
    for (const line of report) t.diagnostic(line);
  } finally {
    service?.stop();
    if (!judgeClosed) await judge.close();
  }
});
