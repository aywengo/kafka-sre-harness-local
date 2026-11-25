import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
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

// Every spawned command gets its own lock file unless a test passes one. The
// default lives in the repo's .state/, which is the same file a real cron tick
// holds, so sharing it would make tests fail whenever a tick was running.
function withLock(args, dir) {
  if (args.includes("--lock")) return args;
  const split = args.indexOf("--");
  const lock = ["--lock", path.join(dir, "loop.lock")];
  if (split === -1) return [...args, ...lock];
  return [...args.slice(0, split), ...lock, ...args.slice(split)];
}

async function run(args, env = process.env) {
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-mem-"));
  return new Promise((resolve) => {
    const child = spawn(process.execPath, ["src/cli.mjs", ...withLock(withMemory(args, memory), memory)], { cwd: root, env });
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

test("slack stays off without a source: no token and no config/slack.json", async () => {
  const env = { ...process.env };
  delete env.SLACK_TOKEN;
  // Pointed at a file that is not there, so a real config/slack.json on this machine cannot change the result.
  const result = await run(["slack", "--config", "config/clusters.example.json", "--slack-config", "/nonexistent/slack.json"], env);
  assert.equal(result.code, 1);
  assert.match(result.stderr, /Slack has no source: set SLACK_TOKEN, or create config\/slack\.json/);
});

test("slack refuses to run when config/slack.json turns it off, even with a token set", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "slack-off-"));
  const file = path.join(dir, "slack.json");
  await writeFile(file, JSON.stringify({ enabled: false }), "utf8");
  // A token is set, and would be used if the file did not say off. The run must stop before any request.
  const env = { ...process.env, SLACK_TOKEN: "xoxp-not-a-real-token" };
  const result = await run(["slack", "--config", "config/clusters.example.json", "--slack-config", file, "--state", path.join(dir, "state.json")], env);
  assert.equal(result.code, 1);
  assert.match(result.stderr, /Slack is turned off: config\/slack\.json has "enabled": false/);
  assert.equal(result.stderr.includes("xoxp-not-a-real-token"), false);
  await assert.rejects(() => readFile(path.join(dir, "state.json"), "utf8"), /ENOENT/, "nothing was polled, so no state was written");
});

test("--llm names a configured model, and an unknown one stops the command before it runs", async () => {
  const outbox = await mkdtemp(path.join(tmpdir(), "kafka-sre-llm-cli-"));
  const base = ["triage", "--file", "incidents/example-lag.json", "--config", "config/clusters.example.json", "--outbox", outbox];
  const unknown = await run([...base, "--llm", "nope"]);
  assert.equal(unknown.code, 1);
  assert.match(unknown.stderr, /Unknown model "nope"\. Choose one of:/);
  const noValue = await run([...base, "--llm"]);
  assert.equal(noValue.code, 1);
  assert.match(noValue.stderr, /--llm needs a model name/);
  // A command that does not call a model never reads the model config, so --no-llm is not tripped up by it.
  const skipped = await run([...base, "--no-llm", "--llm", "nope"]);
  assert.equal(skipped.code, 0, skipped.stderr);
});

test("a model config that is wrong stops a command that needs a model, and says which file", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-llm-bad-"));
  const bad = path.join(dir, "llm.json");
  await writeFile(bad, JSON.stringify({ models: [{ name: "a", baseUrl: "nope" }] }), "utf8");
  const result = await run(["triage", "--file", "incidents/example-lag.json", "--config", "config/clusters.example.json", "--outbox", dir, "--llm-config", bad]);
  assert.equal(result.code, 1);
  assert.match(result.stderr, /llm config model "a" needs "baseUrl"/);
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

async function tickFixture({ healthEvery, stampedMinutesAgo }) {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-cadence-"));
  const { writeFile } = await import("node:fs/promises");
  const now = new Date("2026-11-24T12:00:00.000Z");
  await writeFile(path.join(dir, "clusters.json"), JSON.stringify({
    environments: [{
      name: "x",
      kubeContext: "no-such-context-for-tests",
      ...(healthEvery ? { healthEvery } : {}),
    }],
  }), "utf8");
  // No every or dailyAt: the cadence has to come from the environment.
  await writeFile(path.join(dir, "schedules.json"), JSON.stringify({
    schedules: [{ id: "x-health", cluster: "x", playbook: "strimzi-health", deliver: ["local"] }],
  }), "utf8");
  await writeFile(path.join(dir, "state.json"), JSON.stringify({
    "x-health": new Date(now.getTime() - stampedMinutesAgo * 60_000).toISOString(),
  }), "utf8");
  return [
    "tick", "--no-llm", "--now", now.toISOString(),
    "--config", path.join(dir, "clusters.json"),
    "--schedules", path.join(dir, "schedules.json"),
    "--state", path.join(dir, "state.json"),
    "--outbox", path.join(dir, "outbox"),
  ];
}

test("tick runs a schedule with no cadence of its own at 15m by default", async () => {
  // Stamped 20 minutes ago: past the 15m default, so it is due. The context
  // does not exist, so the read fails; what matters is that it was attempted.
  const due = await run(await tickFixture({ stampedMinutesAgo: 20 }));
  assert.match(due.stderr, /Ran 0 of 1 due schedule/);

  // Stamped 10 minutes ago: not yet.
  const notYet = await run(await tickFixture({ stampedMinutesAgo: 10 }));
  assert.match(notYet.stderr, /No schedule was due\./);
});

test("tick honours a per-environment healthEvery", async () => {
  // 20 minutes ago is due at the 15m default, but not for an hourly environment.
  const hourly = await run(await tickFixture({ healthEvery: "1h", stampedMinutesAgo: 20 }));
  assert.match(hourly.stderr, /No schedule was due\./);

  const hourlyDue = await run(await tickFixture({ healthEvery: "1h", stampedMinutesAgo: 70 }));
  assert.match(hourlyDue.stderr, /Ran 0 of 1 due schedule/);
});

test("the gate rejects a delete", async () => {
  const result = await run(["gate", "--", "kubectl", "delete", "pod", "demo-broker-0"]);
  assert.equal(result.code, 1);
  assert.match(result.stdout, /confirm/);
});
