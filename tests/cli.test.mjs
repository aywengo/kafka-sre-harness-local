import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

function run(args, env = process.env) {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, ["src/cli.mjs", ...args], { cwd: root, env });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("close", (code) => resolve({ code, stdout, stderr }));
  });
}

test("example triage exits clean and names the pod", async () => {
  const outbox = await mkdtemp(path.join(tmpdir(), "kafka-sre-cli-"));
  const result = await run([
    "triage",
    "--file", "incidents/example-lag.json",
    "--config", "config/clusters.example.json",
    "--no-llm",
    "--outbox", outbox,
  ]);
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /demo-broker-0/);
  assert.match(result.stdout, /Europe|CET|GMT\+1|Warsaw/i);
  assert.match(result.stderr, /local: written/);
});

test("slack stays off without a token", async () => {
  const env = { ...process.env };
  delete env.SLACK_TOKEN;
  const result = await run(["slack", "--config", "config/clusters.example.json"], env);
  assert.equal(result.code, 1);
  assert.match(result.stderr, /SLACK_TOKEN is unset/);
});

test("the gate applies the environment trust from config", async () => {
  const prod = await run([
    "gate",
    "--config", "config/clusters.example.json",
    "--", "kubectl", "--context", "prod-strimzi", "-n", "kafka", "delete", "kafka", "payments",
  ]);
  assert.equal(prod.code, 1);
  assert.match(prod.stdout, /^deny:/);
  const lab = await run([
    "gate",
    "--config", "config/clusters.example.json",
    "--", "kubectl", "--context", "kind-lab", "-n", "kafka", "delete", "pod", "lab-broker-0",
  ]);
  assert.equal(lab.code, 0, lab.stdout);
  assert.match(lab.stdout, /^allow:/);
});

test("the gate rejects a delete", async () => {
  const result = await run(["gate", "--", "kubectl", "delete", "pod", "demo-broker-0"]);
  assert.equal(result.code, 1);
  assert.match(result.stdout, /confirm/);
});
