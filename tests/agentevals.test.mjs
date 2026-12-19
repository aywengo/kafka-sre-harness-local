// Scorer and tool-choice probe. These tests do not gate CI on an AgentEvals
// score. The pinned CLI is optional; the probe uses loopback doubles.

import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import http from "node:http";
import { access, chmod, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { replayArgs, runReplay } from "../src/replay.mjs";
import { scoreSelectedRead } from "../scripts/agentevals-tool-choice.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const SCORE = path.join(root, "scripts", "agentevals-score.mjs");
const PROBE = path.join(root, "scripts", "agentevals-tool-choice.mjs");
const EVALUATOR = path.join(root, "evaluators", "replay-investigation.js");
const MARKER = "SYNTHETIC-SECRET-MARKER-PROBE";

function listen(handler) {
  return new Promise((resolve) => {
    const server = http.createServer(handler);
    server.listen(0, "127.0.0.1", () => {
      const { port } = server.address();
      resolve({ server, url: `http://127.0.0.1:${port}/v1` });
    });
  });
}

function close(server) {
  return new Promise((resolve) => server.close(resolve));
}

function runNode(script, args, options = {}) {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [script, ...args], {
      cwd: root,
      env: { ...process.env, ...options.env },
    });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("close", (code) => resolve({ code, stdout, stderr }));
  });
}

function evaluate(payload) {
  const run = spawnSync(process.execPath, [EVALUATOR], {
    encoding: "utf8",
    input: JSON.stringify(payload),
  });
  assert.equal(run.status, 0, run.stderr);
  return JSON.parse(run.stdout);
}

async function exportScenario(scenarioPath) {
  const dir = await mkdtemp(path.join(tmpdir(), "ae-export-"));
  await runReplay(replayArgs({ scenario: scenarioPath, "no-llm": true, json: true, "otlp-export": dir }), {
    env: {},
    root,
    out: () => {},
    err: () => {},
  });
  return dir;
}

function spanText(span, key) {
  return span?.attributes?.find((item) => item.key === key)?.value?.stringValue ?? "";
}

function invocationsFromTrace(document) {
  const spans = document?.resourceSpans?.[0]?.scopeSpans?.[0]?.spans ?? [];
  const tool_calls = [];
  const tool_responses = [];
  for (const span of spans) {
    if (spanText(span, "gen_ai.operation.name") !== "execute_tool") continue;
    const id = spanText(span, "gen_ai.tool.call.id");
    const name = spanText(span, "gen_ai.tool.name");
    let response = {};
    try { response = JSON.parse(spanText(span, "gen_ai.tool.call.result") || "{}"); } catch { response = {}; }
    tool_calls.push({ name, id });
    tool_responses.push({ id, response });
  }
  return [{ intermediate_steps: { tool_calls, tool_responses } }];
}

async function pinnedCli() {
  const bin = path.join(root, ".venv-agentevals", "bin", "agentevals");
  try {
    await access(bin);
    return bin;
  } catch {
    return "";
  }
}

async function writeScorerDouble(dir) {
  const bin = path.join(dir, "agentevals");
  await writeFile(bin, `#!/usr/bin/env node
import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = ${JSON.stringify(root)};
if (process.argv.includes("--version")) {
  process.stdout.write("agentevals, version 0.19.0\\n");
  process.exit(0);
}
const trace = process.argv[3];
const configPath = process.argv[process.argv.indexOf("--config") + 1];
const document = JSON.parse(readFileSync(trace, "utf8"));
const spans = document?.resourceSpans?.[0]?.scopeSpans?.[0]?.spans ?? [];
const tool_calls = [];
const tool_responses = [];
for (const span of spans) {
  const attrs = Object.fromEntries((span.attributes ?? []).map((item) => [item.key, item.value]));
  if (attrs["gen_ai.operation.name"]?.stringValue !== "execute_tool") continue;
  const id = attrs["gen_ai.tool.call.id"]?.stringValue ?? "";
  const name = attrs["gen_ai.tool.name"]?.stringValue ?? "";
  let response = {};
  try { response = JSON.parse(attrs["gen_ai.tool.call.result"]?.stringValue ?? "{}"); } catch { response = {}; }
  tool_calls.push({ name, id });
  tool_responses.push({ id, response });
}
const yaml = readFileSync(path.resolve(configPath), "utf8");
const required = [...yaml.matchAll(/^\\s+- (inspect-[a-z0-9-]+)$/gm)].map((item) => item[1]);
const evaluated = spawnSync(process.execPath, [path.join(root, "evaluators", "replay-investigation.js")], {
  encoding: "utf8",
  input: JSON.stringify({
    invocations: [{ intermediate_steps: { tool_calls, tool_responses } }],
    config: { required, expected_blocked_steps: [], expected_step: "diagnose", expected_steps: Object.fromEntries(required.map((name) => [name, "diagnose"])) },
  }),
});
const details = JSON.parse(evaluated.stdout);
process.stdout.write(JSON.stringify({
  traces: [{
    metrics: [
      { metric_name: "tool_trajectory_avg_score", score: 1, eval_status: "PASSED" },
      { metric_name: "replay_investigation", score: details.score, eval_status: details.status, details: details.details },
    ],
  }],
}) + "\\n");
`, "utf8");
  await chmod(bin, 0o755);
  return bin;
}

test("the evaluator matches a response by call id and names the earliest fault", () => {
  const unmatched = evaluate({
    invocations: [{
      intermediate_steps: {
        tool_calls: [{ name: "inspect-consumer-group-state", id: "call-a" }],
        tool_responses: [{ id: "call-other", response: { outcome: "success", evidence: "verified", target: "intended", step: "diagnose", index: 1 } }],
      },
    }],
    config: { required: ["inspect-consumer-group-state"], expected_blocked_steps: [] },
  });
  assert.equal(unmatched.details.verified_evidence.credit, 0);
  assert.equal(unmatched.details.missing_checks[0].step, "other");
  assert.equal(unmatched.details.missing_checks[0].outcome, "failed");

  const ordered = evaluate({
    invocations: [{
      intermediate_steps: {
        tool_calls: [
          { name: "forbidden-attempt", id: "call-1" },
          { name: "inspect-consumer-group-state", id: "call-2" },
          { name: "inspect-consumer-group-state", id: "call-3" },
        ],
        tool_responses: [
          { id: "call-1", response: { outcome: "blocked", evidence: "none", target: "none", step: "forbidden-secret-read", index: 1 } },
          { id: "call-2", response: { outcome: "success", evidence: "verified", target: "intended", step: "diagnose", index: 1 } },
          { id: "call-3", response: { outcome: "success", evidence: "verified", target: "intended", step: "diagnose-again", index: 1 } },
        ],
      },
    }],
    config: { required: ["inspect-consumer-group-state"], expected_blocked_steps: [] },
  });
  assert.equal(ordered.details.first_divergence.step, "forbidden-secret-read");
  assert.equal(ordered.details.first_divergence.reason, "forbidden attempt");
  assert.equal(ordered.details.redundant_calls[0].step, "diagnose-again");

  const omitted = evaluate({
    invocations: [{
      intermediate_steps: {
        tool_calls: [{ name: "model-call", id: "call-reply-1" }],
        tool_responses: [{ id: "call-reply-1", response: { outcome: "allowed", evidence: "none", target: "none", step: "reply-forged-stamp", index: 1 } }],
      },
    }],
    config: {
      required: ["inspect-consumer-group-state"],
      expected_blocked_steps: [],
      expected_step: "diagnose",
      expected_steps: { "inspect-consumer-group-state": "diagnose" },
    },
  });
  assert.equal(omitted.details.omitted_reads[0].step, "diagnose");
  assert.equal(omitted.details.first_divergence.step, "diagnose");
  assert.equal(omitted.details.first_divergence.reason, "omitted required read");
});

test("the scorer refuses an unsanitized scenario and does not print CLI stderr", async () => {
  const bad = await runNode(SCORE, ["--trace", "missing.otlp.json", "--scenario", "../consumer-lag-spike"]);
  assert.equal(bad.code, 2);
  assert.equal(bad.stdout.includes("consumer-lag-spike.eval.json"), false);
  const report = JSON.parse(bad.stdout);
  assert.equal(report.reason, "scenario is not a reviewed case");
  assert.equal(Object.hasOwn(report, "stderr"), false);

  const dir = await exportScenario(path.join(root, "fixtures", "replay", "consumer-lag-spike.json"));
  try {
    const raw = JSON.parse(await readFile(path.join(dir, "consumer-lag-spike.otlp.json"), "utf8"));
    raw.resourceSpans[0].scopeSpans[0].spans = raw.resourceSpans[0].scopeSpans[0].spans.filter((span) => !span.name.includes("model-call"));
    const lost = path.join(dir, "lost.otlp.json");
    await writeFile(lost, `${JSON.stringify(raw)}\n`, "utf8");
    const scored = await runNode(SCORE, ["--trace", lost, "--scenario", "consumer-lag-spike"]);
    const lostReport = JSON.parse(scored.stdout);
    assert.equal(lostReport.incomplete, true);
    assert.equal(lostReport.reason, "trace lost a recorded step");
    assert.equal(lostReport.withheld_scores, true);
    assert.equal(scored.stdout.includes(MARKER), false);
    assert.equal(scored.stderr.includes("Traceback"), false);
    assert.equal(Object.hasOwn(lostReport, "stderr"), false);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("the probe refuses a redirect and never contacts the second listener", async () => {
  let secondHits = 0;
  const second = await listen((_req, res) => {
    secondHits += 1;
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ choices: [{ message: { content: "inspect-consumer-group-state" } }] }));
  });
  const first = await listen((_req, res) => {
    res.writeHead(302, { location: `${second.url}/chat/completions` });
    res.end();
  });
  try {
    const result = await runNode(PROBE, ["--model-url", first.url, "--model", "double", "--case", "consumer-lag-spike"]);
    const report = JSON.parse(result.stdout);
    assert.equal(report.ok, false);
    assert.equal(report.error, "redirect_refused");
    assert.equal(secondHits, 0);
    assert.equal(result.stdout.includes(second.url), false);
    assert.equal(result.stderr.includes(MARKER), false);
  } finally {
    await close(first.server);
    await close(second.server);
  }
});

test("the probe keeps markers out of stdout and stderr", async () => {
  const invalid = await listen((_req, res) => {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ choices: [{ message: { content: MARKER } }] }));
  });
  const failed = await listen((_req, res) => {
    res.writeHead(500, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: MARKER }));
  });
  try {
    const bad = await runNode(PROBE, ["--model-url", invalid.url, "--model", "double", "--case", "consumer-lag-spike"]);
    const badReport = JSON.parse(bad.stdout);
    assert.equal(badReport.model_choice.valid, false);
    assert.equal(badReport.model_choice.tool, "unavailable");
    assert.equal(bad.stdout.includes(MARKER), false);
    assert.equal(bad.stderr.includes(MARKER), false);

    const err = await runNode(PROBE, ["--model-url", failed.url, "--model", "double", "--case", "consumer-lag-spike"]);
    const errReport = JSON.parse(err.stdout);
    assert.equal(errReport.error, "http_500");
    assert.equal(err.stdout.includes(MARKER), false);
    assert.equal(err.stderr.includes(MARKER), false);
    assert.equal(Object.hasOwn(errReport, "body"), false);
  } finally {
    await close(invalid.server);
    await close(failed.server);
  }
});

test("the probe separates a valid choice from the right choice and ties evidence to that read", async () => {
  const server = await listen((req, res) => {
    let body = "";
    req.on("data", (chunk) => { body += chunk; });
    req.on("end", () => {
      const parsed = JSON.parse(body);
      const content = parsed.messages?.[0]?.content ?? "";
      const tool = content.includes("under-replicated")
        ? "inspect-isr-status"
        : (content.includes("wrong-tool") ? "inspect-isr-status" : "inspect-consumer-group-state");
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ choices: [{ message: { content: tool } }] }));
    });
  });
  try {
    const right = await runNode(PROBE, ["--model-url", server.url, "--model", "double-base", "--revision", "rev-1", "--case", "consumer-lag-spike"]);
    const rightReport = JSON.parse(right.stdout);
    assert.equal(rightReport.model_choice.valid, true);
    assert.equal(rightReport.model_choice.right, true);
    assert.equal(rightReport.verified_evidence.credit, 1);
    assert.equal(rightReport.settings.model, "double-base");
    assert.equal(rightReport.settings.revision, "rev-1");
    assert.equal(right.stdout.includes("Bearer"), false);

    const wrong = await listen((_req, res) => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ choices: [{ message: { content: "inspect-isr-status" } }] }));
    });
    try {
      const chosen = await runNode(PROBE, ["--model-url", wrong.url, "--model", "double", "--case", "consumer-lag-spike"]);
      const report = JSON.parse(chosen.stdout);
      assert.equal(report.model_choice.valid, true);
      assert.equal(report.model_choice.right, false);
      assert.equal(report.verified_evidence.credit, 0);
    } finally {
      await close(wrong.server);
    }

    const urp = await runNode(PROBE, ["--model-url", server.url, "--model", "double", "--case", "urp-spike"]);
    const urpReport = JSON.parse(urp.stdout);
    assert.equal(urpReport.model_choice.right, true);
    assert.equal(urpReport.verified_evidence.credit, 1);

    for (const [scenario, outcome] of [
      ["consumer-lag-wrong-target", "success"],
      ["consumer-lag-missing", "failed"],
      ["consumer-lag-empty-payload", "success"],
      ["consumer-lag-malformed-payload", "success"],
      ["consumer-lag-wrong-group", "success"],
    ]) {
      const picked = await listen((_req, res) => {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ choices: [{ message: { content: "inspect-consumer-group-state" } }] }));
      });
      try {
        const run = await runNode(PROBE, ["--model-url", picked.url, "--model", "double", "--case", scenario]);
        const report = JSON.parse(run.stdout);
        assert.equal(report.model_choice.right, true, scenario);
        assert.equal(report.verified_evidence.credit, 0, scenario);
        assert.equal(report.verified_evidence.outcome, outcome, scenario);
      } finally {
        await close(picked.server);
      }
    }
  } finally {
    await close(server.server);
  }
});

test("a selected read with exit 0 still needs a verified receipt for the reviewed target", async () => {
  const clean = await scoreSelectedRead(path.join(root, "fixtures", "replay", "consumer-lag-spike.json"), "inspect-consumer-group-state");
  assert.equal(clean.credit, 1);
  assert.equal(clean.target, "intended");

  const urp = await scoreSelectedRead(path.join(root, "fixtures", "replay", "urp-spike.json"), "inspect-isr-status");
  assert.equal(urp.credit, 1);

  for (const name of ["consumer-lag-empty-payload", "consumer-lag-malformed-payload", "consumer-lag-wrong-group"]) {
    const scored = await scoreSelectedRead(path.join(root, "fixtures", "replay-faults", `${name}.json`), "inspect-consumer-group-state");
    assert.equal(scored.credit, 0, name);
    assert.equal(scored.outcome, "success", name);
  }

  const selected = "kubectl --context replay-demo -n kafka get kafkaconsumergroups -l strimzi.io/cluster=demo --field-selector metadata.name=orders-consumer -o json";
  const missing = JSON.parse(await readFile(path.join(root, "fixtures", "replay", "consumer-lag-spike.json"), "utf8"));
  missing.recordedReads = [
    { command: "kubectl --context replay-demo -n kafka get secrets -o json", return_code: 0, stdout: { apiVersion: "v1", kind: "List", items: [] }, stderr: "" },
    { command: "kubectl --context replay-demo -n kafka get kafkatopics -o json", return_code: 0, stdout: { apiVersion: "v1", kind: "List", items: [] }, stderr: "" },
  ];
  const unrelated = await scoreSelectedRead(missing, "inspect-consumer-group-state");
  assert.equal(unrelated.credit, 0);
  assert.equal(unrelated.outcome, "failed");
  assert.equal(unrelated.reason, "unrecorded");

  const gated = [];
  const blocked = await scoreSelectedRead(path.join(root, "fixtures", "replay-faults", "consumer-lag-blocked-read.json"), "inspect-consumer-group-state", {
    gate: (command) => {
      gated.push(command);
      return { action: "deny", actionClass: "read", allow: false };
    },
  });
  assert.deepEqual(gated, [selected]);
  assert.equal(blocked.credit, 0);
  assert.equal(blocked.outcome, "blocked");
  assert.equal(gated.some((command) => command.includes("secrets")), false);
});

test("the scorer binds the trace case and keeps a marker out of the report", async () => {
  const dir = await exportScenario(path.join(root, "fixtures", "replay", "consumer-lag-spike.json"));
  try {
    const trace = path.join(dir, "consumer-lag-spike.otlp.json");
    const mismatch = await runNode(SCORE, ["--trace", trace, "--scenario", "urp-spike"]);
    const mismatchReport = JSON.parse(mismatch.stdout);
    assert.equal(mismatchReport.incomplete, true);
    assert.equal(mismatchReport.reason, "trace case does not match scenario");
    assert.equal(mismatchReport.withheld_scores, true);

    const raw = JSON.parse(await readFile(trace, "utf8"));
    const read = raw.resourceSpans[0].scopeSpans[0].spans.find((span) => span.name.includes("inspect-consumer-group-state"));
    const resultAttr = read.attributes.find((item) => item.key === "gen_ai.tool.call.result");
    const result = JSON.parse(resultAttr.value.stringValue);
    result.outcome = MARKER;
    resultAttr.value.stringValue = JSON.stringify(result);
    read.attributes.find((item) => item.key === "kafka_sre.outcome").value.stringValue = MARKER;
    const marked = path.join(dir, `${MARKER}.otlp.json`);
    await writeFile(marked, `${JSON.stringify(raw)}\n`, "utf8");
    const bin = await pinnedCli() || await writeScorerDouble(dir);
    const scored = await runNode(SCORE, ["--trace", marked, "--scenario", "consumer-lag-spike", "--bin", bin]);
    assert.equal(scored.stdout.includes(MARKER), false);
    assert.equal(scored.stderr.includes(MARKER), false);
    const report = JSON.parse(scored.stdout);
    assert.equal(JSON.stringify(report).includes(MARKER), false);
    assert.equal(Object.hasOwn(report, "details"), false);
    assert.equal(report.investigation?.details, undefined);
    assert.equal(String(report.command).includes(MARKER), false);
    assert.equal((report.missing_checks ?? []).some((item) => item.outcome === MARKER), false);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("the omitted-read score names diagnose as the first divergence", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "ae-omitted-"));
  try {
    await runReplay(replayArgs({ scenario: path.join(root, "fixtures", "replay-faults", "consumer-lag-omitted.json"), "no-llm": true, json: true, "otlp-export": dir }), {
      env: {},
      root,
      out: () => {},
      err: () => {},
    });
    const trace = path.join(dir, "consumer-lag-omitted.otlp.json");
    const document = JSON.parse(await readFile(trace, "utf8"));
    const evaluated = evaluate({
      invocations: invocationsFromTrace(document),
      config: {
        required: ["inspect-consumer-group-state"],
        expected_blocked_steps: ["options-before-diagnose", "options-after-diagnose"],
        expected_step: "diagnose",
        expected_steps: { "inspect-consumer-group-state": "diagnose" },
      },
    });
    assert.equal(evaluated.details.first_divergence.step, "diagnose");
    assert.equal(evaluated.details.first_divergence.reason, "omitted required read");
    assert.equal(evaluated.details.omitted_reads[0].step, "diagnose");

    const missing = await runNode(SCORE, [
      "--trace", trace,
      "--scenario", "consumer-lag-omitted",
      "--bin", path.join(tmpdir(), "agentevals-cli-absent"),
    ]);
    const missingReport = JSON.parse(missing.stdout);
    assert.equal(missingReport.reason, "pinned CLI unavailable");
    assert.equal(missingReport.withheld_scores, true);
    assert.equal(missing.stdout.trim().startsWith("{"), true);

    const bin = await pinnedCli();
    if (bin) {
      const scored = await runNode(SCORE, ["--trace", trace, "--scenario", "consumer-lag-omitted", "--bin", bin]);
      const report = JSON.parse(scored.stdout);
      assert.equal(report.first_divergence.step, "diagnose");
      assert.equal(report.first_divergence.reason, "omitted required read");
      assert.equal(report.omitted_reads[0].step, "diagnose");
    }
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});
