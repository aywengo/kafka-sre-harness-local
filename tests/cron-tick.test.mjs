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
    if (stub === "args") { process.stderr.write("ARGS " + process.argv.slice(2).join(" ") + "\\nSLACK=" + (process.env.SLACK_WEBHOOK_URL ?? "unset") + " LLM=" + (process.env.LOCAL_LLM_BASE_URL ?? "unset") + "\\n"); }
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

test("the wrapper never sources .env: it only names the file, for tick to read the model's variables from", async () => {
  const source = await readFile(script, "utf8");
  const code = source.split("\n").filter((line) => !line.trim().startsWith("#")).join("\n");
  // No way for the file's contents to reach the environment from here.
  assert.equal(/source |^\s*\. |set -a|export |\beval\b/m.test(code), false);
  // .env appears only as a file to test for and as the path --llm-env is given.
  const mentions = code.split("\n").filter((line) => /\.env\b/.test(line)).map((line) => line.trim());
  assert.deepEqual(mentions, ['if [ -f .env ]; then llm_env="--llm-env .env"; fi']);
  // The model is no longer switched off for the whole run: each schedule says whether it uses it.
  assert.equal(/--no-llm/.test(code), false);
});

test("tick is told where the model's variables are, when there is an .env, and nothing else from it reaches the run", async () => {
  const root = await fakeRepo();
  await writeFile(path.join(root, ".env"), "SLACK_WEBHOOK_URL=https://hooks.example/secret\nLOCAL_LLM_BASE_URL=http://127.0.0.1:1/v1\n", "utf8");
  const result = runWrapper(root, "args");
  assert.equal(result.status, 0, result.stderr);
  const log = await readLog(root);
  assert.match(log, /ARGS tick --llm-env \.env/, "tick gets the file to read the model's variables from");
  assert.match(log, /SLACK=unset/, "the webhook in .env did not reach the run's environment");
  assert.match(log, /LLM=unset/, "the wrapper itself does not export the model's variables either; tick reads them");
  assert.equal(/--no-llm/.test(log), false);
});

test("with no .env the wrapper passes no --llm-env, and a tick with no model still runs", async () => {
  const root = await fakeRepo();
  const result = runWrapper(root, "args");
  assert.equal(result.status, 0, result.stderr);
  const log = await readLog(root);
  assert.match(log, /ARGS tick\n/);
  assert.equal(log.includes("--llm-env"), false);
});
