import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { rmSync } from "node:fs";
import { chmod, lstat, mkdir, mkdtemp, readFile, readdir, realpath, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { VERIFIER_COMMIT, callVerifier } from "../src/verifier.mjs";
import { PROTECTED_SKILLS } from "../src/memory.mjs";
import {
  STAGE_DIR,
  copyRegularFile,
  loadOverlayConfig,
  parseOverlayConfig,
  stageOverlay,
  verifierLaunch,
} from "../src/verifier-overlay.mjs";

const run = promisify(execFile);
const repo = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const script = path.join(repo, "scripts", "verifier-start.mjs");
const made = [];

async function temp(label) {
  const dir = await mkdtemp(path.join(tmpdir(), `kafka-sre-overlay-${label}-`));
  made.push(dir);
  return dir;
}

async function put(root, relative, text = "A short generic note.\n") {
  const file = path.join(root, relative);
  await mkdir(path.dirname(file), { recursive: true });
  await writeFile(file, text, "utf8");
  return file;
}

// Every file under dir, relative and sorted, each a regular file with one link.
async function staged(dir) {
  const out = [];
  async function walk(current) {
    for (const name of await readdir(current)) {
      const full = path.join(current, name);
      const info = await lstat(full);
      if (info.isDirectory()) {
        assert.equal(info.mode & 0o077, 0, `${full} mode`);
        await walk(full);
      } else {
        assert.equal(info.isFile(), true, `${full} is a regular file`);
        assert.equal(info.nlink, 1, `${full} link count`);
        assert.equal(info.mode & 0o077, 0, `${full} mode`);
        out.push(path.relative(dir, full).split(path.sep).join("/"));
      }
    }
  }
  await walk(dir);
  return out.sort();
}

process.on("exit", () => {
  for (const dir of made) rmSync(dir, { recursive: true, force: true });
});

test("the launch plan binds loopback only, over http, at the pinned commit", () => {
  const plan = verifierLaunch({ env: {}, overlayDir: null, port: 8765 });
  assert.equal(plan.command, "uvx");
  assert.deepEqual(plan.args, [
    "--from",
    `git+https://github.com/aywengo/kafka-sre-verifier-mcp@${VERIFIER_COMMIT}`,
    "kafka-sre-verifier-mcp",
    "--transport",
    "http",
    "--host",
    "127.0.0.1",
    "--port",
    "8765",
    "--audit-log",
  ]);
  assert.equal(plan.args.includes("--overlay-dir"), false);
  const plans = [
    plan,
    verifierLaunch({ env: {}, overlayDir: ".state/verifier-overlay", port: 8765 }),
    verifierLaunch({ env: {}, port: 8765, riskJudge: { enabled: true, url: "http://127.0.0.1:8081/v1", model: "judge-model", timeoutMs: 2000 } }),
    verifierLaunch({ env: { KAFKA_SRE_VERIFIER_URL: "http://[::1]:9002" } }),
  ];
  for (const each of plans) {
    assert.equal(each.args.filter((arg) => arg === "--audit-log").length, 1);
    assert.equal(each.args.includes("--bind-non-loopback"), false);
  }
  const local = verifierLaunch({ env: { KAFKA_SRE_VERIFIER_URL: "http://localhost:9001" } });
  assert.equal(local.args[local.args.indexOf("--host") + 1], "127.0.0.1");
  assert.equal(local.args[local.args.indexOf("--port") + 1], "9001");
  const six = verifierLaunch({ env: { KAFKA_SRE_VERIFIER_URL: "http://[::1]:9002" } });
  assert.equal(six.args[six.args.indexOf("--host") + 1], "::1");
  assert.equal(six.args[six.args.indexOf("--port") + 1], "9002");
  const zero = verifierLaunch({ env: {}, port: 0 });
  assert.equal(zero.args[zero.args.indexOf("--port") + 1], "0");
  assert.ok(zero.args.includes(`git+https://github.com/aywengo/kafka-sre-verifier-mcp@${VERIFIER_COMMIT}`));
});

test("the env argument is the only source of the verifier URL", () => {
  const saved = process.env.KAFKA_SRE_VERIFIER_URL;
  process.env.KAFKA_SRE_VERIFIER_URL = "http://verifier.example.invalid:9999";
  try {
    for (const env of [{}, { KAFKA_SRE_VERIFIER_URL: "" }, { KAFKA_SRE_VERIFIER_URL: "  " }]) {
      const plan = verifierLaunch({ env });
      assert.equal(plan.args[plan.args.indexOf("--host") + 1], "127.0.0.1");
      assert.equal(plan.args[plan.args.indexOf("--port") + 1], "8765");
    }
    assert.throws(() => verifierLaunch({ env: { KAFKA_SRE_VERIFIER_URL: "http://0.0.0.0:8765" } }), /KAFKA_SRE_VERIFIER_URL/);
  } finally {
    if (saved === undefined) delete process.env.KAFKA_SRE_VERIFIER_URL;
    else process.env.KAFKA_SRE_VERIFIER_URL = saved;
  }
});

test("copyRegularFile refuses a symlink, a directory and an oversize file, and copies a regular one", async () => {
  const root = await temp("copy");
  const outside = await temp("copy-out");
  const target = await put(outside, "other.md", "OUTSIDE-FILE-CONTENT\n");
  await symlink(target, path.join(root, "link.md"));
  assert.equal(await copyRegularFile(path.join(root, "link.md"), path.join(root, "out-link.md")), false);
  await assert.rejects(lstat(path.join(root, "out-link.md")), { code: "ENOENT" });
  await mkdir(path.join(root, "dir.md"));
  assert.equal(await copyRegularFile(path.join(root, "dir.md"), path.join(root, "out-dir.md")), false);
  await put(root, "big.md", "x".repeat(262145));
  assert.equal(await copyRegularFile(path.join(root, "big.md"), path.join(root, "out-big.md")), false);
  assert.equal(await copyRegularFile(path.join(root, "missing.md"), path.join(root, "out-missing.md")), false);
  await put(root, "ok.md", "fine\n");
  assert.equal(await copyRegularFile(path.join(root, "ok.md"), path.join(root, "out-ok.md")), true);
  assert.equal(await readFile(path.join(root, "out-ok.md"), "utf8"), "fine\n");
  // A symlink that is the only runbook stages nothing.
  const only = await temp("copy-only");
  await mkdir(path.join(only, "runbooks"));
  await symlink(target, path.join(only, "runbooks", "only.md"));
  assert.deepEqual(await stageOverlay(only, { runbooks: true, skills: [] }), { dir: null, files: 0, skipped: 1 });
});

test("a verifier URL that is not plain loopback http yields no argument list", () => {
  for (const url of [
    "http://verifier.example.invalid:8765",
    "http://0.0.0.0:8765",
    "https://127.0.0.1:8765",
    "http://127.0.0.1:8765/v1",
    "http://user:pass@127.0.0.1:8765",
    "http://user@127.0.0.1:8765",
    "http://[::]:8765",
    "http://broker.example.invalid:9001",
    "not a url",
  ]) {
    assert.throws(() => verifierLaunch({ env: { KAFKA_SRE_VERIFIER_URL: url }, overlayDir: null }), /KAFKA_SRE_VERIFIER_URL/, url);
  }
  assert.throws(() => verifierLaunch({ env: {}, port: 70000 }), /port/);
  assert.throws(() => verifierLaunch({ env: {}, port: "abc" }), /port/);
});

test("an overlay path on the command line is relative", () => {
  const plan = verifierLaunch({ env: {}, overlayDir: STAGE_DIR, port: 1 });
  assert.deepEqual(plan.args.slice(-2), ["--overlay-dir", ".state/verifier-overlay"]);
  for (const bad of ["/abs/dir", "../up", "a/../b", "~/x", "C:\\x", "file:///x", ""]) {
    assert.throws(() => verifierLaunch({ env: {}, overlayDir: bad }), /relative/, bad);
  }
});

test("no runbooks and no skills stage nothing, leave no stage, and add no --overlay-dir", async () => {
  const root = await temp("none");
  const config = await loadOverlayConfig(root);
  assert.deepEqual(config, { runbooks: true, skills: [] });
  const result = await stageOverlay(root, config);
  assert.deepEqual(result, { dir: null, files: 0, skipped: 0 });
  await assert.rejects(lstat(path.join(root, STAGE_DIR)), { code: "ENOENT" });
  assert.equal(verifierLaunch({ env: {}, overlayDir: result.dir }).args.includes("--overlay-dir"), false);
  // An empty runbooks folder and runbooks switched off both stage nothing too.
  await mkdir(path.join(root, "runbooks"));
  assert.equal((await stageOverlay(root, config)).dir, null);
  await put(root, "runbooks/a.md");
  const off = await stageOverlay(root, { runbooks: false, skills: [] });
  assert.equal(off.dir, null);
  await assert.rejects(lstat(path.join(root, STAGE_DIR)), { code: "ENOENT" });
});

test("staging copies notes with their paths and skips what the service would refuse", async () => {
  const root = await temp("stage");
  const outside = await temp("outside");
  const secret = "OUTSIDE-FILE-CONTENT-MUST-NOT-APPEAR";
  await put(outside, "other.md", `${secret}\n`);
  await put(outside, "dir/inner.md", `${secret}\n`);
  await put(root, "runbooks/isr-shrink.md", "ISR note.\n");
  await put(root, "runbooks/team/disk.yaml", "title: Disk\nkind: note\nbody: Disk note.\n");
  await put(root, "runbooks/team/deep/lag.yml", "title: Lag\nkind: note\nbody: Lag note.\n");
  await put(root, "runbooks/.hidden.md", "hidden\n");
  await put(root, "runbooks/.hiddendir/a.md", "hidden\n");
  await put(root, "runbooks/notes.txt", "text\n");
  await put(root, "runbooks/bad name.md", "space\n");
  await put(root, "runbooks/-lead.md", "dash\n");
  await put(root, "runbooks/big.md", "x".repeat(262145));
  await symlink(path.join(outside, "other.md"), path.join(root, "runbooks/link.md"));
  await symlink(path.join(outside, "dir"), path.join(root, "runbooks/linkdir"));
  const result = await stageOverlay(root, { runbooks: true, skills: [] });
  assert.equal(result.dir, ".state/verifier-overlay");
  assert.equal(result.files, 3);
  assert.equal(result.skipped >= 8, true, `skipped ${result.skipped}`);
  const dir = path.join(root, result.dir);
  assert.deepEqual(await staged(dir), [
    "runbooks/isr-shrink.md",
    "runbooks/team/deep/lag.yml",
    "runbooks/team/disk.yaml",
  ]);
  for (const file of await staged(dir)) {
    assert.equal((await readFile(path.join(dir, file), "utf8")).includes(secret), false, file);
  }
  assert.equal((await readFile(path.join(dir, "runbooks/isr-shrink.md"), "utf8")), "ISR note.\n");
  // The source files are untouched and the copies are not links to them.
  assert.equal((await lstat(path.join(root, "runbooks/isr-shrink.md"))).nlink, 1);
  assert.equal((await lstat(path.join(dir, "runbooks"))).isSymbolicLink(), false);
});

test("a symlinked runbooks root is skipped and counted, and a deep folder is cut at eight levels", async () => {
  const root = await temp("root-link");
  const outside = await temp("root-out");
  await put(outside, "a.md", "OUTSIDE\n");
  await symlink(outside, path.join(root, "runbooks"));
  const linked = await stageOverlay(root, { runbooks: true, skills: [] });
  assert.deepEqual(linked, { dir: null, files: 0, skipped: 1 });

  const deep = await temp("deep");
  await put(deep, "runbooks/a/b/c/d/e/f/g/ok.md");
  await put(deep, "runbooks/a/b/c/d/e/f/g/h/toodeep.md");
  const result = await stageOverlay(deep, { runbooks: true, skills: [] });
  assert.equal(result.files, 1);
  assert.equal(result.skipped, 1);
  assert.deepEqual(await staged(path.join(deep, result.dir)), ["runbooks/a/b/c/d/e/f/g/ok.md"]);
});

test("the stage is rebuilt from empty each time", async () => {
  const root = await temp("rebuild");
  await put(root, "runbooks/old.md");
  const first = await stageOverlay(root, { runbooks: true, skills: [] });
  assert.deepEqual(await staged(path.join(root, first.dir)), ["runbooks/old.md"]);
  await rm(path.join(root, "runbooks/old.md"));
  await put(root, "runbooks/new.md");
  await put(root, `${STAGE_DIR}/stray.md`, "left over\n");
  const second = await stageOverlay(root, { runbooks: true, skills: [] });
  assert.deepEqual(await staged(path.join(root, second.dir)), ["runbooks/new.md"]);
  await rm(path.join(root, "runbooks/new.md"));
  assert.equal((await stageOverlay(root, { runbooks: true, skills: [] })).dir, null);
  await assert.rejects(lstat(path.join(root, STAGE_DIR)), { code: "ENOENT" });
});

test("a stage that sits behind a symlinked .state is refused, and nothing outside is removed", async () => {
  const root = await temp("state-link");
  const outside = await temp("state-out");
  await put(outside, "verifier-overlay/keep.md", "keep\n");
  await symlink(outside, path.join(root, ".state"));
  await put(root, "runbooks/a.md");
  await assert.rejects(stageOverlay(root, { runbooks: true, skills: [] }), /\.state/);
  assert.equal(await readFile(path.join(outside, "verifier-overlay/keep.md"), "utf8"), "keep\n");
});

test("an existing .state keeps its mode, and a missing one is created private", async () => {
  const root = await temp("state-mode");
  await put(root, "runbooks/a.md");
  await mkdir(path.join(root, ".state"), { mode: 0o755 });
  await chmod(path.join(root, ".state"), 0o755);
  await stageOverlay(root, { runbooks: true, skills: [] });
  assert.equal((await lstat(path.join(root, ".state"))).mode & 0o777, 0o755);
  assert.equal((await lstat(path.join(root, STAGE_DIR))).mode & 0o077, 0);

  const fresh = await temp("state-new");
  await put(fresh, "runbooks/a.md");
  await stageOverlay(fresh, { runbooks: true, skills: [] });
  assert.equal((await lstat(path.join(fresh, ".state"))).mode & 0o077, 0);
});

test("a configured memory skill is staged as skills/<name>/SKILL.md", async () => {
  const root = await temp("skill");
  await put(root, "skills/demo-memory/SKILL.md", "---\nname: demo-memory\n---\nA curated note.\n");
  await put(root, "skills/demo-memory/other.md", "not staged\n");
  await put(root, "runbooks/a.md");
  const config = parseOverlayConfig({ overlay: { runbooks: true, skills: ["demo-memory"] } });
  const result = await stageOverlay(root, config);
  assert.equal(result.files, 2);
  assert.deepEqual(await staged(path.join(root, result.dir)), ["runbooks/a.md", "skills/demo-memory/SKILL.md"]);
  const only = await stageOverlay(root, { runbooks: false, skills: ["demo-memory"] });
  assert.deepEqual(await staged(path.join(root, only.dir)), ["skills/demo-memory/SKILL.md"]);
});

test("a shipped skill, a bad name, a missing skill, an unknown key and a wrong type are each refused", async () => {
  const root = await temp("refuse");
  assert.equal(PROTECTED_SKILLS.has("kafka-sre"), true);
  for (const name of ["kafka-sre", ...PROTECTED_SKILLS]) {
    assert.throws(() => parseOverlayConfig({ overlay: { skills: [name] } }), /ships with the repo/, name);
  }
  for (const name of ["../x", "a/b", "A", "-a", "", ".", "a".repeat(65), 7, null]) {
    assert.throws(() => parseOverlayConfig({ overlay: { skills: [name] } }), /bad skill name/, String(name));
  }
  assert.throws(() => parseOverlayConfig({ overlay: { skills: ["demo", "demo"] } }), /twice/);
  assert.throws(() => parseOverlayConfig({ overlay: { extra: 1 } }), /unknown key/);
  assert.throws(() => parseOverlayConfig({ extra: 1 }), /unknown key/);
  assert.throws(() => parseOverlayConfig({ overlay: { runbooks: "yes" } }), /true or false/);
  assert.throws(() => parseOverlayConfig({ overlay: { skills: "demo" } }), /array/);
  assert.throws(() => parseOverlayConfig({ overlay: [] }), /object/);
  assert.throws(() => parseOverlayConfig([]), /object/);
  assert.throws(() => parseOverlayConfig(null), /object/);
  await assert.rejects(stageOverlay(root, { runbooks: true, skills: ["no-such-skill"] }), /no skills\/no-such-skill\/SKILL\.md/);
  await mkdir(path.join(root, "skills/empty-skill"), { recursive: true });
  await assert.rejects(stageOverlay(root, { runbooks: true, skills: ["empty-skill"] }), /SKILL\.md/);
  await assert.rejects(stageOverlay(root, { runbooks: true, skills: ["kafka-sre"] }), /ships with the repo/);
  await assert.rejects(stageOverlay(root, { runbooks: true, skills: ["../x"] }), /bad skill name/);
});

test("the config file is read from config/verifier.json and bad files are errors", async () => {
  const root = await temp("config");
  await put(root, "config/verifier.json", JSON.stringify({ overlay: { runbooks: false, skills: ["demo-memory"] } }));
  assert.deepEqual(await loadOverlayConfig(root), { runbooks: false, skills: ["demo-memory"] });
  await put(root, "config/verifier.json", "{ not json");
  await assert.rejects(loadOverlayConfig(root), /not valid JSON/);
  await put(root, "config/verifier.json", JSON.stringify({ overlay: { runbooks: 1 } }));
  await assert.rejects(loadOverlayConfig(root), /true or false/);
  const example = JSON.parse(await readFile(path.join(repo, "config", "verifier.example.json"), "utf8"));
  assert.deepEqual(parseOverlayConfig(example), { runbooks: true, skills: [] });
});

test("the staged folder and the overlay argument are relative and never start with a slash", async () => {
  const root = await temp("relative");
  await put(root, "runbooks/a.md");
  const result = await stageOverlay(root, { runbooks: true, skills: [] });
  const plan = verifierLaunch({ env: {}, overlayDir: result.dir, port: 0 });
  const value = plan.args[plan.args.indexOf("--overlay-dir") + 1];
  for (const text of [result.dir, value]) {
    assert.equal(path.isAbsolute(text), false);
    assert.equal(text.startsWith("/"), false);
  }
  for (const arg of plan.args) assert.equal(arg.includes(root), false, arg);
});

test("runbooks/ and .state/ stay ignored, and no runbook is tracked", async () => {
  const ignore = await readFile(path.join(repo, ".gitignore"), "utf8");
  const lines = ignore.split("\n").map((line) => line.trim());
  assert.ok(lines.includes("/runbooks/"));
  assert.ok(lines.includes(".state/"));
  assert.ok(lines.includes("config/*.json"));
  const ignored = await run("git", ["check-ignore", "runbooks/x.md", ".state/verifier-overlay/runbooks/x.md", "config/verifier.json"], { cwd: repo });
  assert.equal(ignored.stdout.trim().split("\n").length, 3);
  const tracked = await run("git", ["ls-files", "runbooks"], { cwd: repo });
  assert.equal(tracked.stdout, "");
});

test("scripts/verifier-start.mjs --print stages, prints the plan, and starts nothing", async () => {
  const root = await temp("print");
  const emptyBin = await temp("print-bin");
  await put(root, "runbooks/a.md");
  const env = { PATH: emptyBin, KAFKA_SRE_VERIFIER_URL: "http://127.0.0.1:9100" };
  const out = await run(process.execPath, [script, "--print", "--root", root], { env });
  const lines = out.stdout.trim().split("\n");
  assert.equal(lines.length, 1);
  const plan = JSON.parse(lines[0]);
  assert.deepEqual(plan, verifierLaunch({ env, overlayDir: ".state/verifier-overlay" }));
  assert.equal(plan.args.at(-1), ".state/verifier-overlay");
  assert.match(out.stderr, /1 files staged from runbooks\/ and skills\/ into \.state\/verifier-overlay/);
  assert.deepEqual(await staged(path.join(root, STAGE_DIR)), ["runbooks/a.md"]);
  assert.equal(out.stdout.includes(root), false);
  assert.equal(out.stderr.includes(root), false);
});

test("scripts/verifier-start.mjs says so with no overlay, and refuses a bad config or URL", async () => {
  const root = await temp("print-none");
  const emptyBin = await temp("print-none-bin");
  const env = { PATH: emptyBin };
  const none = await run(process.execPath, [script, "--print", "--root", root], { env });
  assert.equal(JSON.parse(none.stdout).args.includes("--overlay-dir"), false);
  assert.match(none.stderr, /no runbooks or skills found.*no knowledge base is loaded/);
  await put(root, "config/verifier.json", JSON.stringify({ overlay: { skills: ["kafka-sre"] } }));
  await assert.rejects(run(process.execPath, [script, "--print", "--root", root], { env }), (error) => {
    assert.notEqual(error.code, 0);
    assert.equal(error.stdout, "");
    assert.match(error.stderr, /ships with the repo/);
    return true;
  });
  await rm(path.join(root, "config/verifier.json"));
  await assert.rejects(run(process.execPath, [script, "--print", "--root", root], { env: { ...env, KAFKA_SRE_VERIFIER_URL: "http://0.0.0.0:8765" } }), (error) => {
    assert.notEqual(error.code, 0);
    assert.equal(error.stdout, "");
    return true;
  });
  await assert.rejects(run(process.execPath, [script, "--bind", "0.0.0.0"], { env }), (error) => error.code === 2);
});

test("a missing uvx gives one plain line and a non-zero exit", async () => {
  const root = await temp("no-uvx");
  const emptyBin = await temp("no-uvx-bin");
  await assert.rejects(run(process.execPath, [script, "--root", root], { env: { PATH: emptyBin } }), (error) => {
    assert.notEqual(error.code, 0);
    assert.match(error.stderr, /uvx was not found/);
    return true;
  });
});

function startService(args, cwd) {
  const child = spawn("uvx", args, {
    cwd,
    detached: true,
    stdio: ["ignore", "ignore", "pipe"],
    env: { ...process.env, GIT_TERMINAL_PROMPT: "0" },
  });
  const state = { stderr: "" };
  child.stderr.setEncoding("utf8");
  child.stderr.on("data", (chunk) => { state.stderr += chunk; });
  const exited = new Promise((resolve) => child.on("exit", (code) => resolve(code)));
  const closed = new Promise((resolve) => child.on("close", (code) => resolve(code)));
  child.on("error", () => {});
  const stop = () => {
    try { process.kill(-child.pid, "SIGTERM"); } catch { child.kill("SIGTERM"); }
  };
  const lineWith = (event) => state.stderr.split("\n").find((item) => item.includes(`"event":"${event}"`));
  const listening = () => new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`service did not listen\n${state.stderr.slice(-2000)}`)), 150000);
    const poll = setInterval(() => {
      const line = lineWith("listening");
      if (!line) return;
      clearTimeout(timer);
      clearInterval(poll);
      resolve(JSON.parse(line));
    }, 50);
    exited.then((code) => {
      clearTimeout(timer);
      clearInterval(poll);
      if (!lineWith("listening")) reject(new Error(`service exited ${code}\n${state.stderr.slice(-2000)}`));
    });
  });
  return { child, state, exited, closed, stop, listening, lineWith };
}

function strings(value, out = []) {
  if (typeof value === "string") out.push(value);
  else if (Array.isArray(value)) for (const item of value) strings(item, out);
  else if (value && typeof value === "object") for (const [key, item] of Object.entries(value)) { out.push(key); strings(item, out); }
  return out;
}

const RUNBOOK = `---
title: ISR shrink on a broker
kind: runbook
component: kafka
version: "3.9"
conditions:
  - Under-replicated partitions stay above zero for five minutes
  - An ISR shrink was logged on one broker
required_collectors:
  - ksre:collector/inspect-isr-status
---
Look at the in-sync replica set of the affected partitions first. Then compare broker load and network. Change nothing until the cause is known.
`;

const SKILL = `---
name: demo-memory
description: Notes kept about partition reassignment throttles.
---
Partition reassignment throttle notes. Set a throttle before moving partitions and remove it when the move is done.
`;

test("the real service serves the staged runbook, binds loopback, and refuses 0.0.0.0", { timeout: 400000 }, async () => {
  const root = await temp("real");
  await put(root, "runbooks/isr-shrink.md", RUNBOOK);
  await put(root, "skills/demo-memory/SKILL.md", SKILL);
  await put(root, "config/verifier.json", JSON.stringify({ overlay: { runbooks: true, skills: ["demo-memory"] } }));
  const result = await stageOverlay(root, await loadOverlayConfig(root));
  assert.equal(result.dir, ".state/verifier-overlay");
  assert.equal(result.files, 2);
  const plan = verifierLaunch({ env: {}, overlayDir: result.dir, port: 0 });
  const service = startService(plan.args, root);
  try {
    const listening = await service.listening();
    assert.equal(listening.host, "127.0.0.1");
    assert.equal(Number.isInteger(listening.port) && listening.port > 0, true);
    const loaded = service.lineWith("kb-loaded");
    assert.ok(loaded, service.state.stderr);
    const options = { baseUrl: `http://127.0.0.1:${listening.port}`, timeoutMs: 5000 };
    const replies = [];
    for (const [tool, args] of [["lookup_kb", { query: "isr shrink" }], ["lookup_fact_frames", { component: "kafka" }]]) {
      const reply = await callVerifier(tool, args, options);
      replies.push(reply.envelope);
      assert.equal(reply.status, 200, tool);
      assert.equal(reply.envelope.result.verdict, "pass", tool);
      assert.equal(reply.envelope.result.claim_status, "cited", tool);
      const record = reply.envelope.details.records.find((item) => item.source.path === "runbooks/isr-shrink.md");
      assert.ok(record, `${tool} returned ${JSON.stringify(reply.envelope.details.records.map((item) => item.id))}`);
      assert.equal(record.provenance, "org-overlay", tool);
      assert.match(record.id, /^overlay:runbooks\/isr-shrink\.md#/, tool);
      assert.equal(record.version, "3.9", tool);
      assert.equal(record.component, "kafka", tool);
      assert.equal(record.conditions.length, 2, tool);
      assert.deepEqual(record.required_collectors, ["ksre:collector/inspect-isr-status"], tool);
    }
    const skill = await callVerifier("lookup_kb", { query: "partition reassignment throttle" }, options);
    assert.equal(skill.envelope.result.verdict, "pass", service.state.stderr);
    const skillRecord = skill.envelope.details.records.find((item) => item.source.path === "skills/demo-memory/SKILL.md");
    assert.ok(skillRecord, service.state.stderr);
    assert.equal(skillRecord.provenance, "org-overlay");
    replies.push(skill.envelope);
    const roots = [root, await realpath(root)];
    for (const text of strings(replies)) {
      for (const absolute of roots) assert.equal(text.includes(absolute), false, text.slice(0, 80));
    }
    // --audit-log: the service writes its own record to stderr, after the reply.
    // Wait until the three lines are there, then stop and read only after the
    // process closes, so the pipe is complete.
    const auditRecords = () => service.state.stderr.split("\n").flatMap((line) => {
      try {
        const parsed = JSON.parse(line);
        return parsed && typeof parsed === "object" && !Array.isArray(parsed) && !Object.hasOwn(parsed, "event") ? [parsed] : [];
      } catch {
        return [];
      }
    }).filter((item) => item.schema_version === 1
      && typeof item.request_hash === "string" && /^sha256:[0-9a-f]{64}$/.test(item.request_hash)
      && item.transport === "http");
    for (let waited = 0; auditRecords().length < 3 && waited < 5000; waited += 100) {
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    service.stop();
    const closed = await Promise.race([
      service.closed,
      new Promise((resolve) => setTimeout(() => resolve("timeout"), 20000)),
    ]);
    assert.notEqual(closed, "timeout", "the service did not close");
    const found = auditRecords();
    assert.equal(found.length, 3, `expected three audit records\n${service.state.stderr.slice(-2000)}`);
    const pair = (item) => [item.tool, item.final_verdict];
    assert.deepEqual(found.map(pair), [
      ["lookup_kb", "pass"],
      ["lookup_fact_frames", "pass"],
      ["lookup_kb", "pass"],
    ]);
    const hashes = found.map((item) => item.request_hash);
    assert.equal(new Set(hashes).size, 3, hashes.join("\n"));
    const lookups = found.filter((item) => item.tool === "lookup_kb" && item.final_verdict === "pass");
    assert.equal(lookups.length, 2);
    assert.notEqual(lookups[0].request_hash, lookups[1].request_hash);
    assert.equal(found.filter((item) => item.tool === "lookup_fact_frames" && item.final_verdict === "pass").length, 1);
    for (const item of found) assert.equal(item.verifier.verdict, item.final_verdict);
    for (const line of service.state.stderr.split("\n")) {
      for (const absolute of roots) assert.equal(line.includes(absolute), false, line.slice(0, 80));
    }
  } finally {
    service.stop();
  }

  const open = startService([
    "--from",
    `git+https://github.com/aywengo/kafka-sre-verifier-mcp@${VERIFIER_COMMIT}`,
    "kafka-sre-verifier-mcp",
    "--transport",
    "http",
    "--host",
    "0.0.0.0",
    "--port",
    "0",
  ], root);
  try {
    let timer;
    const late = new Promise((resolve) => { timer = setTimeout(() => resolve("timeout"), 150000); });
    const code = await Promise.race([open.exited, late]);
    clearTimeout(timer);
    assert.notEqual(code, "timeout", "the service kept running on 0.0.0.0");
    assert.notEqual(code, 0);
    assert.equal(open.lineWith("listening"), undefined, open.state.stderr);
  } finally {
    open.stop();
  }
});
