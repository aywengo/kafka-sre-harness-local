import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { chmod, copyFile, mkdir, mkdtemp, readFile, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const script = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "scripts", "cron-tick.sh");

// A throwaway repo root holding the real wrapper and a stub `tick`, so the
// wrapper's logging rules can be checked without touching a cluster. STUB says
// what the stub prints; the wrapper cds to its own parent directory.
async function fakeRepo() {
  const root = await mkdtemp(path.join(tmpdir(), "kafka-sre-cron-"));
  await mkdir(path.join(root, "scripts"));
  await mkdir(path.join(root, "src"));
  await copyFile(script, path.join(root, "scripts", "cron-tick.sh"));
  await chmod(path.join(root, "scripts", "cron-tick.sh"), 0o755);
  await writeFile(path.join(root, "src", "cli.mjs"), `
    const stub = process.env.STUB;
    if (stub === "quiet") { process.stderr.write("No schedule was due.\\n"); }
    if (stub === "ran") { process.stdout.write("# FULL REPORT BODY\\n"); process.stderr.write("local: written outbox/x.md\\nRan 1 of 1 due schedule(s).\\n"); }
    if (stub === "fail") { process.stderr.write("stg-health: stg is unreachable\\nRan 0 of 1 due schedule(s).\\n"); process.exitCode = 1; }
    if (stub === "busy") { process.stderr.write("Another loop is running: tick (pid 1). Skipping this tick.\\n"); }
  `, "utf8");
  return root;
}

function runWrapper(root, stub, extraEnv = {}) {
  const result = spawnSync("/bin/sh", [path.join(root, "scripts", "cron-tick.sh")], {
    // A cron-like environment: no inherited secrets, just what is needed to find node.
    env: { HOME: process.env.HOME, PATH: `${path.dirname(process.execPath)}:/usr/bin:/bin`, STUB: stub, ...extraEnv },
    encoding: "utf8",
  });
  return result;
}

async function readLog(root) {
  try {
    return await readFile(path.join(root, ".state", "tick.log"), "utf8");
  } catch {
    return "";
  }
}

test("a quiet tick leaves no log and exits 0", async () => {
  const root = await fakeRepo();
  const result = runWrapper(root, "quiet");
  assert.equal(result.status, 0, result.stderr);
  assert.equal(await readLog(root), "");
});

test("a tick that ran is logged with its own messages, but not the full report", async () => {
  const root = await fakeRepo();
  const result = runWrapper(root, "ran");
  assert.equal(result.status, 0, result.stderr);
  const log = await readLog(root);
  assert.match(log, /exit=0/);
  assert.match(log, /Ran 1 of 1 due schedule\(s\)\./);
  assert.equal(log.includes("FULL REPORT BODY"), false, "reports live in outbox/, not in the log");
});

test("a failing tick is logged and its exit code is passed on", async () => {
  const root = await fakeRepo();
  const result = runWrapper(root, "fail");
  assert.equal(result.status, 1);
  const log = await readLog(root);
  assert.match(log, /exit=1/);
  assert.match(log, /stg is unreachable/);
});

test("a skipped tick (another loop running) is logged but is not a failure", async () => {
  const root = await fakeRepo();
  const result = runWrapper(root, "busy");
  assert.equal(result.status, 0);
  assert.match(await readLog(root), /Skipping this tick/);
});

test("the log is rotated once it passes 1 MB", async () => {
  const root = await fakeRepo();
  await mkdir(path.join(root, ".state"));
  await writeFile(path.join(root, ".state", "tick.log"), "x".repeat(1048577), "utf8");
  runWrapper(root, "ran");
  assert.equal((await stat(path.join(root, ".state", "tick.log.1"))).size, 1048577);
  assert.ok((await stat(path.join(root, ".state", "tick.log"))).size < 1000, "a fresh log was started");
});

test("the wrapper never reads .env, so a cron run cannot hold a Slack webhook", async () => {
  const source = await readFile(script, "utf8");
  const code = source.split("\n").filter((line) => !line.trim().startsWith("#")).join("\n");
  assert.equal(/\.env\b|source |^\s*\. /m.test(code), false);
  assert.match(code, /--no-llm/);
});
