// Scorer and tool-choice probe. These tests do not gate CI on an AgentEvals
// score. The pinned CLI is optional; the probe uses loopback doubles.

import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import http from "node:http";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { replayArgs, runReplay } from "../src/replay.mjs";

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
  assert.equal(unmatched.details.missing_checks[0].step, "");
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

    for (const [scenario, outcome] of [
      ["consumer-lag-wrong-target", "success"],
      ["consumer-lag-missing", "failed"],
      ["consumer-lag-blocked-read", "blocked"],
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
