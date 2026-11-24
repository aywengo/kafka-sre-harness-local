import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

function withMemory(args, memory) {
  if (args.includes("--memory")) return args;
  const split = args.indexOf("--");
  if (split === -1) return [...args, "--memory", memory];
  return [...args.slice(0, split), "--memory", memory, ...args.slice(split)];
}

async function run(args, env = process.env) {
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-mem-"));
  return new Promise((resolve) => {
    const child = spawn(process.execPath, ["src/cli.mjs", ...withMemory(args, memory)], { cwd: root, env });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("close", (code) => resolve({ code, stdout, stderr, memory }));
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
  const month = new Date().toISOString().slice(0, 7);
  const journal = await readFile(path.join(result.memory, "actions", month, "log.jsonl"), "utf8");
  assert.match(journal, /consumer-lag fixture/);
  assert.equal(journal.includes("orders-group"), false);
  assert.equal(journal.includes("SHOULD_NOT_APPEAR"), false);
  const index = JSON.parse(await readFile(path.join(result.memory, "actions", "index.json"), "utf8"));
  assert.equal(index.latest, month);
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

test("connect runs the environment's configured command and prints its output", async () => {
  const configDir = await mkdtemp(path.join(tmpdir(), "kafka-sre-connect-"));
  const configPath = path.join(configDir, "clusters.json");
  await import("node:fs/promises").then(({ writeFile }) => writeFile(configPath, JSON.stringify({
    environments: [{
      name: "stg",
      kubeContext: "stg-ctx",
      connect: { command: "/bin/echo", args: ["Tunnel", "established."] },
    }],
  }), "utf8"));
  const result = await run(["connect", "--cluster", "stg", "--config", configPath]);
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /Tunnel established\./);
});

test("connect exits non-zero and still reports when the command fails", async () => {
  const configDir = await mkdtemp(path.join(tmpdir(), "kafka-sre-connect-"));
  const configPath = path.join(configDir, "clusters.json");
  await import("node:fs/promises").then(({ writeFile }) => writeFile(configPath, JSON.stringify({
    environments: [{
      name: "stg",
      kubeContext: "stg-ctx",
      connect: { command: "/bin/false", args: [] },
    }],
  }), "utf8"));
  const result = await run(["connect", "--cluster", "stg", "--config", configPath]);
  assert.equal(result.code, 1);
});

test("connect refuses an environment with no connect configured", async () => {
  const result = await run(["connect", "--cluster", "demo", "--config", "config/clusters.example.json"]);
  assert.equal(result.code, 1);
  assert.match(result.stderr, /no connect command configured/);
});

async function heldLock(owner) {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-busy-"));
  const lock = path.join(dir, "loop.lock");
  // Held by this test process, which is alive for as long as the test runs.
  await import("node:fs/promises").then(({ writeFile }) => writeFile(lock, JSON.stringify({
    owner, pid: process.pid, at: new Date().toISOString(), token: "t",
  }), "utf8"));
  return lock;
}

test("tick skips quietly with exit 0 when another loop holds the lock", async () => {
  const lock = await heldLock("dashboard check");
  const result = await run(["tick", "--lock", lock, "--schedules", "config/schedules.example.json", "--config", "config/clusters.example.json"]);
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stderr, /Another loop is running: dashboard check/);
  assert.match(result.stderr, /Skipping this tick/);
  assert.equal(result.stdout, "", "a skipped tick reads nothing and prints no report");
});

test("health and connect refuse with exit 1 when another loop holds the lock", async () => {
  const lock = await heldLock("tick");
  const health = await run(["health", "--cluster", "demo", "--lock", lock, "--config", "config/clusters.example.json", "--no-llm"]);
  assert.equal(health.code, 1);
  assert.match(health.stderr, /Another loop is running: tick/);

  const connect = await run(["connect", "--cluster", "prod", "--lock", lock, "--config", "config/clusters.example.json"]);
  assert.equal(connect.code, 1);
  assert.match(connect.stderr, /Another loop is running: tick/);
});

test("the lock is released after a command ends, so the next one runs", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-free-"));
  const lock = path.join(dir, "loop.lock");
  const first = await run(["connect", "--cluster", "demo", "--lock", lock, "--config", "config/clusters.example.json"]);
  assert.match(first.stderr, /no connect command configured/);
  const second = await run(["connect", "--cluster", "demo", "--lock", lock, "--config", "config/clusters.example.json"]);
  assert.match(second.stderr, /no connect command configured/, "not 'Another loop is running'");
});

test("the gate rejects a delete", async () => {
  const result = await run(["gate", "--", "kubectl", "delete", "pod", "demo-broker-0"]);
  assert.equal(result.code, 1);
  assert.match(result.stdout, /confirm/);
});
