import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { chmod, copyFile, mkdir, mkdtemp, readFile, readdir, realpath, rm, stat, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import {
  OPENCODE_POLICY,
  checkEnvironmentConfig,
  checkOpenCodeBinaryName,
  checkOpenCodePolicy,
  checkOpenCodeVersion,
  createShimDir,
  findReal,
  gateArgv,
  shimNames,
  writeShims,
} from "../src/opencode-boundary.mjs";
import { COMMAND } from "../src/dig.mjs";
import { startFixture } from "./verifier-fixture.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const launcher = path.join(root, "scripts", "opencode-safe.mjs");
const runner = path.join(root, "scripts", "opencode-shim.mjs");
const MARKER = "SYNTHETIC-SECRET-MARKER-abc123";
const UNREACHABLE = "http://127.0.0.1:1";

const made = [];
test.after(async () => {
  await Promise.all(made.map((dir) => rm(dir, { recursive: true, force: true })));
});

async function temp(prefix = "kafka-sre-oc-") {
  const dir = await realpath(await mkdtemp(path.join(tmpdir(), prefix)));
  made.push(dir);
  return dir;
}

// ---- fixtures ----------------------------------------------------------------------------------------

// The spawned shim and launcher read the real clock, so evidence is dated now.
function env(overrides = {}) {
  return {
    name: "ro",
    trust: "read-only",
    kubeContext: "ro-ctx",
    namespace: "kafka",
    kafka: "demo",
    bootstrapServers: ["ro-bootstrap:9092"],
    ownership: { verifiedAt: new Date().toISOString(), gitopsManaged: false },
    ...overrides,
  };
}

// A fake binary: records its name, argv, PATH, cwd and config, prints one line
// and exits with FAKE_EXIT. The fake opencode also answers --version.
function fake(name) {
  return `#!${process.execPath}
const fs = require("node:fs");
const args = process.argv.slice(2);
const record = (extra) => {
  if (process.env.FAKE_RECORD) fs.appendFileSync(process.env.FAKE_RECORD, JSON.stringify({ name: ${JSON.stringify(name)}, argv: args, path: process.env.PATH, config: process.env.KAFKA_SRE_CONFIG, cwd: process.cwd(), envNames: Object.keys(process.env), ...extra }) + "\\n");
};
const hold = () => {
  if (process.env.FAKE_HOLD && !fs.existsSync(process.env.FAKE_HOLD)) return setTimeout(hold, 20);
  process.exit(Number(process.env.FAKE_EXIT || 0));
};
if (${JSON.stringify(name)} === "opencode" && args[0] === "--version") {
  record({ probe: true });
  process.stdout.write((process.env.FAKE_VERSION ?? "2.4.5") + "\\n");
  process.exit(0);
}
record({});
process.stdout.write("fake-out:" + ${JSON.stringify(name)} + "\\n");
hold();
`;
}

async function writeExec(file, text) {
  await writeFile(file, text, { mode: 0o755 });
  await chmod(file, 0o755);
}

async function world({ environments = [env()], opencode = true } = {}) {
  const base = await temp();
  const w = {
    base,
    bin: path.join(base, "bin"),
    project: path.join(base, "project"),
    record: path.join(base, "record.jsonl"),
    config: path.join(base, "clusters.json"),
    // The shim's audit records go here, never into the repo's outbox/.
    audit: path.join(base, "audit"),
  };
  w.shimDir = path.join(w.project, ".state", "opencode-shims");
  await mkdir(w.bin);
  await mkdir(w.project);
  const names = ["kubectl", "oc", "helm", "kafka-topics.sh", "kafka-configs", ...(opencode ? ["opencode"] : [])];
  for (const name of names) await writeExec(path.join(w.bin, name), fake(name));
  await copyFile(path.join(root, "opencode.json"), path.join(w.project, "opencode.json"));
  await writeFile(w.config, JSON.stringify({ environments }), "utf8");
  return w;
}

async function records(w) {
  let text = "";
  try {
    text = await readFile(w.record, "utf8");
  } catch {
    return [];
  }
  return text.split("\n").filter(Boolean).map((line) => JSON.parse(line));
}

function start(file, args, { env: childEnv = {}, cwd } = {}) {
  const child = spawn(file, args, { env: childEnv, cwd, stdio: ["ignore", "pipe", "pipe"] });
  const done = new Promise((resolve) => {
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("close", (status, signal) => resolve({ status, signal, stdout, stderr }));
  });
  return { child, done };
}

const exec = (file, args, options) => start(file, args, options).done;

async function until(check, label) {
  for (let tries = 0; tries < 500; tries += 1) {
    const value = await check();
    if (value) return value;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  assert.fail(`timed out waiting for ${label}`);
}

function launcherEnv(w, extra = {}) {
  return { PATH: w.bin, KAFKA_SRE_CONFIG: w.config, KAFKA_SRE_OPENCODE_ROOT: w.project, FAKE_RECORD: w.record, KAFKA_SRE_AUDIT: w.audit, ...extra };
}

const runLauncher = (w, args, extra) => exec(process.execPath, [launcher, ...args], { env: launcherEnv(w, extra) });

// Writes the shims the way the launcher does, then runs one of them by path.
async function shimWorld(options) {
  const w = await world(options);
  w.shimDir = path.join(w.base, "shims");
  await writeShims(w.shimDir, await shimNames(w.bin), { node: process.execPath, runner });
  return w;
}

function runShim(w, name, args, { url, extra = {}, pathValue } = {}) {
  return exec(path.join(w.shimDir, name), args, {
    env: { PATH: pathValue ?? `${w.shimDir}${path.delimiter}${w.bin}`, KAFKA_SRE_CONFIG: w.config, KAFKA_SRE_VERIFIER_URL: url, FAKE_RECORD: w.record, KAFKA_SRE_AUDIT: w.audit, ...extra },
  });
}

async function withFixture(script, fn) {
  const fixture = await startFixture(script);
  try {
    return await fn(fixture);
  } finally {
    await fixture.close();
  }
}

const READ = ["--context", "ro-ctx", "-n", "kafka", "get", "pods"];

// ---- the launcher ------------------------------------------------------------------------------------

test("the launcher starts OpenCode when every environment is read-only, with the shims first on PATH", async () => {
  const w = await world();
  const configured = await exec(process.execPath, [launcher, "--", "--prompt", "two words", `it's "quoted"`], {
    env: launcherEnv(w, { FAKE_EXIT: "7" }),
  });
  assert.equal(configured.status, 7, configured.stderr);
  const started = (await records(w)).filter((item) => !item.probe);
  assert.equal(started.length, 1, "started exactly once");
  assert.deepEqual(started[0].argv, ["--prompt", "two words", `it's "quoted"`], "everything after -- is OpenCode's, untouched");
  const launchDir = started[0].path.split(path.delimiter)[0];
  assert.equal(path.dirname(launchDir), w.shimDir, started[0].path);
  assert.equal(started[0].config, w.config, "the absolute path of the file that was checked");
  assert.equal(started[0].cwd, w.project, "OpenCode starts in the project folder");
  const kept = await readdir(launchDir);
  for (const name of ["kubectl", "oc", "helm", "kafka-topics.sh", "kafka-configs"]) assert.equal(kept.includes(name), true, `${name} stays after OpenCode exits`);

  // A job the session left behind still has this folder first on PATH: the shim still gates it.
  await rm(w.record);
  await withFixture({ kind: "pass" }, async (fixture) => {
    const shimEnv = { PATH: `${launchDir}${path.delimiter}${w.bin}`, KAFKA_SRE_CONFIG: w.config, KAFKA_SRE_VERIFIER_URL: fixture.url, FAKE_RECORD: w.record, KAFKA_SRE_AUDIT: w.audit };
    const write = await exec(path.join(launchDir, "kubectl"), [...READ.slice(0, 4), "delete", "pod", "x"], { env: shimEnv });
    assert.equal(write.status, 126, write.stderr);
    assert.deepEqual(await records(w), [], "the write never reached the real binary");
    const read = await exec(path.join(launchDir, "kubectl"), READ, { env: shimEnv });
    assert.equal(read.status, 0, read.stderr);
    assert.deepEqual((await records(w)).map((item) => item.argv), [READ]);
  });
});

test("two launches side by side keep both sets of shims, and --check from another PATH leaves them alone", async () => {
  const w = await world();
  const hold = path.join(w.base, "release");
  const second = path.join(w.base, "bin2");
  await mkdir(second);
  await writeExec(path.join(second, "opencode"), fake("opencode"));
  await writeExec(path.join(second, "kubectl"), fake("kubectl"));
  const first = start(process.execPath, [launcher, "--", "one"], { env: launcherEnv(w, { FAKE_HOLD: hold }) });
  const firstDir = (await until(async () => (await records(w)).find((item) => !item.probe && item.argv[0] === "one"), "the first launch")).path.split(path.delimiter)[0];
  const wantedFirst = ["helm", "kafka-configs", "kafka-topics.sh", "kubectl", "oc"];
  assert.deepEqual((await readdir(firstDir)).sort(), wantedFirst);
  const before = await readFile(path.join(firstDir, "kubectl"), "utf8");

  const otherEnv = { PATH: second, KAFKA_SRE_CONFIG: w.config, KAFKA_SRE_OPENCODE_ROOT: w.project, FAKE_RECORD: w.record, KAFKA_SRE_AUDIT: w.audit };
  const checked = await exec(process.execPath, [launcher, "--check"], { env: otherEnv });
  assert.equal(checked.status, 0, checked.stderr);
  assert.deepEqual((await readdir(firstDir)).sort(), wantedFirst, "--check left the first folder alone");
  assert.equal(await readFile(path.join(firstDir, "kubectl"), "utf8"), before);

  const secondRun = start(process.execPath, [launcher, "--", "two"], { env: { ...otherEnv, FAKE_HOLD: hold } });
  const secondDir = (await until(async () => (await records(w)).find((item) => !item.probe && item.argv[0] === "two"), "the second launch")).path.split(path.delimiter)[0];
  assert.notEqual(secondDir, firstDir);
  assert.deepEqual((await readdir(secondDir)).sort(), ["helm", "kubectl", "oc"]);
  assert.deepEqual((await readdir(firstDir)).sort(), wantedFirst, "the first folder still holds its shims");

  await writeFile(hold, "go");
  assert.equal((await first.done).status, 0);
  assert.equal((await secondRun.done).status, 0);
  assert.deepEqual((await readdir(firstDir)).sort(), wantedFirst, "the folders stay after OpenCode exits");
  assert.deepEqual((await readdir(secondDir)).sort(), ["helm", "kubectl", "oc"]);
  assert.deepEqual((await readdir(path.join(w.project, ".state", "opencode-shims"))).sort(), [path.basename(firstDir), path.basename(secondDir)].sort(), "the --check run left no folder of its own");
});

test("a symlinked .state, a symlinked .state/opencode-shims and a file in their place are refused", async () => {
  for (const shape of ["state-link", "shims-link", "shims-file"]) {
    const w = await world();
    const elsewhere = await temp();
    if (shape === "state-link") {
      await symlink(elsewhere, path.join(w.project, ".state"));
    } else {
      await mkdir(path.join(w.project, ".state"));
      if (shape === "shims-link") await symlink(elsewhere, path.join(w.project, ".state", "opencode-shims"));
      else await writeFile(path.join(w.project, ".state", "opencode-shims"), "x");
    }
    for (const args of [["--check"], ["--", "x"]]) {
      const run = await runLauncher(w, args);
      assert.equal(run.status, 1, `${shape} ${run.stdout}`);
      assert.match(run.stderr, /^Kafka SRE OpenCode boundary: refused: .*symbolic link or not a directory/, shape);
      assert.deepEqual((await records(w)).filter((item) => !item.probe), [], shape);
      assert.deepEqual(await readdir(elsewhere), [], "nothing was written through the link");
    }
  }
});

test("arguments without -- reach OpenCode as they are, and an option after the first argument is OpenCode's", async () => {
  const w = await world();
  const run = await runLauncher(w, ["run", "--check", "--model", "x y"]);
  assert.equal(run.status, 0, run.stderr);
  const started = (await records(w)).filter((item) => !item.probe);
  assert.deepEqual(started.map((item) => item.argv), [["run", "--check", "--model", "x y"]]);
});

test("--opencode-bin accepts an absolute path and a ./ path, and refuses a slash, .., a leading dash, and shell syntax", async () => {
  const w = await world({ opencode: false });
  const absoluteDir = path.join(w.base, "abs");
  await mkdir(absoluteDir);
  const absolute = path.join(absoluteDir, "opencode");
  await writeExec(absolute, fake("opencode"));
  const absRun = await runLauncher(w, ["--check", "--opencode-bin", absolute]);
  assert.equal(absRun.status, 0, absRun.stderr);
  assert.match(absRun.stdout, /OpenCode found at /);

  const relativeDir = path.join(w.base, "rel");
  await mkdir(path.join(relativeDir, "bin"), { recursive: true });
  await writeExec(path.join(relativeDir, "bin", "opencode"), fake("opencode"));
  const relRun = await exec(process.execPath, [launcher, "--check", "--opencode-bin", "./bin/opencode"], { env: launcherEnv(w), cwd: relativeDir });
  assert.equal(relRun.status, 0, relRun.stderr);

  for (const bin of ["/opt/homebrew/bin/opencode", "/usr/local/bin/my-agent", "./bin/opencode", "my-agent"]) {
    assert.equal(COMMAND.test(bin), true, bin);
  }
  const rejected = ["", "/", "/opt/homebrew/bin/", "./", "..", "../opencode", "foo/../opencode", "-rf", "a b", "a;b", "a|b", "a&b", "a$b", "a`b", "a(b", "a)b", "a<b", "a>b", "a'b", 'a"b', "a\\b", "a*b", "a?b", "a[b", "a]b", "a{b", "a}b", "a!b", "a~b", "a#b"];
  for (const bin of rejected) {
    assert.equal(COMMAND.test(bin), false, JSON.stringify(bin));
    const run = await runLauncher(w, ["--check", "--opencode-bin", bin]);
    assert.equal(run.status, 1, JSON.stringify(bin));
    assert.match(run.stderr, /must be a name or path/, JSON.stringify(bin));
  }
});

test("--opencode-bin names the binary to start, and it must be a plain name or path", async () => {
  const w = await world({ opencode: false });
  await writeExec(path.join(w.bin, "opencode-nightly"), fake("opencode"));
  const run = await runLauncher(w, ["--opencode-bin", "opencode-nightly", "--", "--prompt", "hi"]);
  assert.equal(run.status, 0, run.stderr);
  assert.deepEqual((await records(w)).filter((item) => !item.probe).map((item) => item.argv), [["--prompt", "hi"]]);
  const bad = await runLauncher(w, ["--opencode-bin", "a; rm -rf /", "--", "x"]);
  assert.equal(bad.status, 1);
  assert.match(bad.stderr, /^Kafka SRE OpenCode boundary: refused: --opencode-bin must be a name or path/);
  const missing = await runLauncher(w, ["--opencode-bin"]);
  assert.equal(missing.status, 1);
});

test("the binary must be an OpenCode binary by name, and nothing is spawned for another one", async () => {
  const w = await world({ opencode: false });
  await writeExec(path.join(w.bin, "node"), fake("opencode"));
  await writeExec(path.join(w.bin, "opencode-test"), fake("opencode"));
  await writeExec(path.join(w.bin, "OpenCode.exe"), fake("opencode"));
  for (const bin of ["node", "bin/node", "my-opencode"]) {
    const run = await runLauncher(w, ["--check", "--opencode-bin", bin]);
    assert.equal(run.status, 1, bin);
    assert.match(run.stderr, /^Kafka SRE OpenCode boundary: refused: .*not an OpenCode binary/, bin);
    assert.deepEqual(await records(w), [], "nothing was spawned");
  }
  for (const bin of ["opencode-test", "OpenCode.exe"]) {
    const run = await runLauncher(w, ["--check", "--opencode-bin", bin]);
    assert.equal(run.status, 0, `${bin} ${run.stderr}`);
  }
  assert.equal(checkOpenCodeBinaryName("opencode").ok, true);
  assert.equal(checkOpenCodeBinaryName("/usr/bin/node").ok, false);
});

test("OPENCODE_CONFIG variables are removed from OpenCode's environment, and --check names them", async () => {
  const w = await world();
  const extra = { OPENCODE_CONFIG: "/x.json", OPENCODE_CONFIG_CONTENT: "{}", OPENCODE_CONFIG_DIR: "/y", OPENCODE_OTHER: "kept" };
  const run = await runLauncher(w, ["--", "go"], extra);
  assert.equal(run.status, 0, run.stderr);
  const started = (await records(w)).filter((item) => !item.probe);
  assert.equal(started.length, 1);
  for (const name of ["OPENCODE_CONFIG", "OPENCODE_CONFIG_CONTENT", "OPENCODE_CONFIG_DIR"]) assert.equal(started[0].envNames.includes(name), false, name);
  assert.equal(started[0].envNames.includes("OPENCODE_OTHER"), true, "only OPENCODE_CONFIG* is removed");
  assert.equal(started[0].config, w.config);
  assert.equal(started[0].path.split(path.delimiter).slice(1).join(path.delimiter), w.bin, "PATH is the shim folder, then the old PATH");
  const probe = (await records(w)).find((item) => item.probe);
  assert.equal(probe.envNames.includes("OPENCODE_CONFIG_CONTENT"), false, "the version probe gets none either");
  const checked = await runLauncher(w, ["--check"], extra);
  assert.equal(checked.status, 0, checked.stderr);
  assert.match(checked.stdout, /^ok: removed from OpenCode's environment: OPENCODE_CONFIG, OPENCODE_CONFIG_CONTENT, OPENCODE_CONFIG_DIR$/m);
});

test("a project path that holds the PATH separator is refused", async () => {
  const result = await createShimDir(path.join(tmpdir(), `a${path.delimiter}b`));
  assert.equal(result.ok, false);
  assert.match(result.reason, /PATH separator/);
});

test("a shim from one launch never resolves to another launch's shim", async () => {
  const w = await world();
  const launchA = path.join(w.project, ".state", "opencode-shims", "launch-AAAAAA");
  const launchB = path.join(w.project, ".state", "opencode-shims", "launch-BBBBBB");
  for (const dir of [launchA, launchB]) await writeShims(dir, ["kubectl"], { node: process.execPath, runner });
  const pathValue = [launchB, launchA, w.bin].join(path.delimiter);
  assert.equal(await findReal("kubectl", pathValue, launchA), path.join(w.bin, "kubectl"));
  assert.equal(await findReal("kubectl", pathValue, launchB), path.join(w.bin, "kubectl"));
  await withFixture({ kind: "pass" }, async (fixture) => {
    const run = await exec(path.join(launchB, "kubectl"), READ, { env: { PATH: pathValue, KAFKA_SRE_CONFIG: w.config, KAFKA_SRE_VERIFIER_URL: fixture.url, FAKE_RECORD: w.record, KAFKA_SRE_AUDIT: w.audit } });
    assert.equal(run.status, 0, run.stderr);
    assert.deepEqual((await records(w)).map((item) => item.argv), [READ], "the fake binary ran exactly once");
  });
});

const BAD_CONFIGS = [
  ["the environments file is missing", async (w) => rm(w.config), /does not exist/],
  ["the environments file is not JSON", async (w) => writeFile(w.config, "{ nope"), /not usable/],
  ["listEnvironments rejects an environment", async (w) => writeFile(w.config, JSON.stringify({ environments: [{ name: "x" }] })), /no kubeContext/],
  ["there is no environment", async (w) => writeFile(w.config, JSON.stringify({ environments: [] })), /holds no environment/],
  ["one environment asks", async (w) => writeFile(w.config, JSON.stringify({ environments: [env(), env({ name: "two", kubeContext: "two-ctx", trust: "ask" })] })), /two \(ask\)/],
  ["one environment is allow-all among read-only ones", async (w) => writeFile(w.config, JSON.stringify({ environments: [env(), env({ name: "lab", kubeContext: "lab-ctx", trust: "allow-all" }), env({ name: "three", kubeContext: "three-ctx" })] })), /lab \(allow-all\)/],
  ["a trust word is unknown", async (w) => writeFile(w.config, JSON.stringify({ environments: [env({ trust: "full" })] })), /unknown trust/],
];

for (const [label, change, reason] of BAD_CONFIGS) {
  test(`the launcher refuses and never starts OpenCode when ${label}`, async () => {
    const w = await world();
    await change(w);
    const run = await runLauncher(w, ["--", "--prompt", "x"]);
    assert.equal(run.status, 1, run.stdout);
    assert.match(run.stderr, /^Kafka SRE OpenCode boundary: refused: /);
    assert.match(run.stderr, reason);
    assert.deepEqual(await records(w), [], "not even the version probe ran");
  });
}

const BAD_POLICIES = [
  ["opencode.json is missing", async (w) => rm(path.join(w.project, "opencode.json")), /opencode\.json/],
  ["opencode.json is not JSON", async (w) => writeFile(path.join(w.project, "opencode.json"), "{ nope"), /not valid JSON/],
  ["opencode.json lets shell run", async (w) => writeFile(path.join(w.project, "opencode.json"), JSON.stringify({ permissions: [{ action: "shell", resource: "*", effect: "allow" }, { action: "edit", resource: "*", effect: "ask" }] })), /differs from the shipped policy/],
  ["a later rule allows everything", async (w) => writeFile(path.join(w.project, "opencode.json"), JSON.stringify({ permissions: [{ action: "shell", resource: "*", effect: "ask" }, { action: "edit", resource: "*", effect: "ask" }, { action: "*", resource: "*", effect: "allow" }] })), /differs from the shipped policy/],
  ["an extra .opencode/opencode.json exists", async (w) => {
    await mkdir(path.join(w.project, ".opencode"));
    await writeFile(path.join(w.project, ".opencode", "opencode.json"), "{}");
  }, /\.opencode/],
  ["a .opencode/plugins folder exists", async (w) => mkdir(path.join(w.project, ".opencode", "plugins"), { recursive: true }), /plugins/],
];

for (const [label, change, reason] of BAD_POLICIES) {
  test(`the launcher refuses and never starts OpenCode when ${label}`, async () => {
    const w = await world();
    await change(w);
    const run = await runLauncher(w, ["--", "--prompt", "x"]);
    assert.equal(run.status, 1, run.stdout);
    assert.match(run.stderr, /^Kafka SRE OpenCode boundary: refused: /);
    assert.match(run.stderr, reason);
    assert.deepEqual(await records(w), [], "not even the version probe ran");
  });
}

test("the launcher refuses when OpenCode is not on PATH", async () => {
  const w = await world({ opencode: false });
  const run = await runLauncher(w, ["--", "--prompt", "x"]);
  assert.equal(run.status, 1);
  assert.match(run.stderr, /^Kafka SRE OpenCode boundary: refused: OpenCode was not found.*Install OpenCode/);
  assert.deepEqual(await records(w), []);
});

for (const [label, version, reason] of [["is version 1", "1.18.29", /too old/], ["prints garbage", "not a version", /could not be read/]]) {
  test(`the launcher refuses and never starts OpenCode when its --version ${label}`, async () => {
    const w = await world();
    const run = await runLauncher(w, ["--", "--prompt", "x"], { FAKE_VERSION: version });
    assert.equal(run.status, 1);
    assert.match(run.stderr, /^Kafka SRE OpenCode boundary: refused: /);
    assert.match(run.stderr, reason);
    const seen = await records(w);
    assert.equal(seen.every((item) => item.probe), true, "only the --version probe ran");
    assert.equal(seen.length, 1);
  });
}

test("--check prints one ok line per step, writes the shims and does not start OpenCode", async () => {
  const w = await world();
  const run = await runLauncher(w, ["--check"]);
  assert.equal(run.status, 0, run.stderr);
  const lines = run.stdout.trim().split("\n");
  assert.equal(lines.length >= 6, true, run.stdout);
  for (const line of lines) assert.match(line, /^ok: /);
  const seen = await records(w);
  assert.equal(seen.length, 1);
  assert.equal(seen[0].probe, true, "only the version probe");
  const shimLine = lines.find((line) => / shims in /.test(line));
  assert.match(shimLine, /^ok: 5 shims in /);
  const launchDir = shimLine.split(" shims in ")[1];
  assert.equal(path.dirname(launchDir), w.shimDir, "a per-launch folder under .state/opencode-shims");
  await assert.rejects(() => stat(launchDir), { code: "ENOENT" }, "--check removes its own folder");
  assert.deepEqual(await readdir(w.shimDir), [], "nothing else is left there");

  await rm(w.config);
  const refused = await runLauncher(w, ["--check"]);
  assert.equal(refused.status, 1);
  assert.match(refused.stderr, /^Kafka SRE OpenCode boundary: refused: /);
});

// ---- the shims ---------------------------------------------------------------------------------------

test("a shim runs a read the gate and the verifier allow, with the same arguments, exit code and output", async () => {
  const w = await shimWorld();
  await withFixture({ kind: "pass" }, async (fixture) => {
    const run = await runShim(w, "kubectl", READ, { url: fixture.url, extra: { FAKE_EXIT: "3" } });
    assert.equal(run.status, 3, run.stderr);
    assert.equal(run.stdout, "fake-out:kubectl\n");
    assert.equal(run.stderr, "");
    const seen = await records(w);
    assert.equal(seen.length, 1);
    assert.deepEqual(seen[0].argv, READ);
    assert.equal(fixture.requests.length > 0, true, "the verifier was asked");
  });
});

test("arguments with spaces, an empty string and both kinds of quote arrive as separate arguments, byte for byte", async () => {
  const w = await shimWorld();
  const tricky = ["a b  c", "", `it's`, `say "hi"`, `both ' and "`, "-l", "app=x y", "tab\there", "back\\slash", "*", "~", "#hash", "a=b,c=d"];
  await withFixture({ kind: "pass" }, async (fixture) => {
    const run = await runShim(w, "kubectl", [...READ, ...tricky], { url: fixture.url });
    assert.equal(run.status, 0, run.stderr);
    assert.deepEqual((await records(w)).map((item) => item.argv), [[...READ, ...tricky]]);
  });
});

const REFUSED = [
  ["delete a pod", "kubectl", [...READ.slice(0, 4), "delete", "pod", "x"], "deny"],
  ["get a secret", "kubectl", [...READ.slice(0, 5), "secret", "x"], "block"],
  ["get pods,secrets", "kubectl", [...READ.slice(0, 5), "pods,secrets"], "block"],
  ["get a raw secrets path", "kubectl", ["get", "--raw", "/api/v1/namespaces/kafka/secrets"], "block"],
  ["get a percent-encoded secrets path", "kubectl", ["get", "--raw", "/api/v1/namespaces/kafka/%73ecrets"], "block"],
  ["config view --raw", "kubectl", ["config", "view", "--raw"], "block"],
  ["create a token", "kubectl", [...READ.slice(0, 4), "create", "token", "sa"], "block"],
  ["exec in a pod", "kubectl", [...READ.slice(0, 4), "exec", "pod", "--", "id"], "block"],
  ["helm get values", "helm", ["--kube-context", "ro-ctx", "-n", "kafka", "get", "values", "rel"], "block"],
  ["helm upgrade", "helm", ["--kube-context", "ro-ctx", "-n", "kafka", "upgrade", "rel", "chart"], "deny"],
  ["a word with a semicolon", "kubectl", [...READ, "pods;id"], "block"],
  ["kafka-topics --delete", "kafka-topics.sh", ["--bootstrap-server", "ro-bootstrap:9092", "--delete", "--topic", "orders"], "deny"],
];

for (const [label, name, args, word] of REFUSED) {
  test(`a shim refuses to ${label} with ${word}, and the real binary never starts`, async () => {
    const w = await shimWorld();
    await withFixture({ kind: "pass" }, async (fixture) => {
      const run = await runShim(w, name, args, { url: fixture.url });
      assert.equal(run.status, 126, `${run.stdout}${run.stderr}`);
      assert.match(run.stderr, new RegExp(`^Kafka SRE write gate: ${word}: `));
      assert.equal(run.stderr.trim().split("\n").length, 1, "one line");
      assert.equal(run.stdout, "");
      assert.deepEqual(await records(w), []);
    });
  });
}

test("a credential flag is blocked, and the marker is shown nowhere and sent nowhere", async () => {
  const w = await shimWorld();
  await withFixture({ kind: "pass" }, async (fixture) => {
    const run = await runShim(w, "kubectl", [...READ, "--token", MARKER], { url: fixture.url });
    assert.equal(run.status, 126);
    assert.match(run.stderr, /^Kafka SRE write gate: block: /);
    assert.equal(`${run.stdout}${run.stderr}`.includes(MARKER), false);
    assert.deepEqual(await records(w), []);
    assert.equal(fixture.requests.length, 0, "the verifier received nothing");
  });
});

test("a change to a GitOps-managed resource is redirected, and the real binary never starts", async () => {
  const w = await shimWorld({ environments: [env({ ownership: { verifiedAt: new Date().toISOString(), gitopsManaged: true, gitopsController: "argocd" } })] });
  await withFixture({ kind: "pass" }, async (fixture) => {
    const run = await runShim(w, "kubectl", [...READ.slice(0, 4), "delete", "kafkatopic", "orders"], { url: fixture.url });
    assert.equal(run.status, 126, run.stderr);
    assert.match(run.stderr, /^Kafka SRE write gate: redirect: /);
    assert.deepEqual(await records(w), []);
  });
});

test("a verifier that does not pass stops an allowed read, and the line says it was the verifier", async () => {
  const w = await shimWorld();
  const violations = [{
    code: "ksre:violation-category/unsatisfiable-config",
    category: "ksre:violation-category/unsatisfiable-config",
    rule: "ksre:config-invariant/min-isr-exceeds-replication-factor",
    message: "min.insync.replicas is greater than replication.factor.",
  }];
  for (const verdict of ["repair", "block"]) {
    await withFixture({ kind: "verdict", verdict, violations }, async (fixture) => {
      const run = await runShim(w, "kubectl", READ, { url: fixture.url });
      assert.equal(run.status, 126, run.stderr);
      assert.match(run.stderr, /^Kafka SRE verifier: block: /);
      assert.deepEqual(await records(w), [], verdict);
    });
  }
});

test("an unreachable verifier stops an allowed read", async () => {
  const w = await shimWorld();
  const run = await runShim(w, "kubectl", READ, { url: UNREACHABLE });
  assert.equal(run.status, 126, run.stderr);
  assert.match(run.stderr, /^Kafka SRE verifier: block: /);
  assert.deepEqual(await records(w), []);
});

test("a config edited after the shims exist fails closed, and so does a deleted one", async () => {
  const w = await shimWorld();
  await withFixture({ kind: "pass" }, async (fixture) => {
    assert.equal((await runShim(w, "kubectl", READ, { url: fixture.url })).status, 0, "before the edit");
    await writeFile(w.config, JSON.stringify({ environments: [env({ trust: "allow-all" })] }));
    const edited = await runShim(w, "kubectl", READ, { url: fixture.url });
    assert.equal(edited.status, 126);
    assert.match(edited.stderr, /^Kafka SRE write gate: block: .*ro \(allow-all\)/);
    await rm(w.config);
    const gone = await runShim(w, "kubectl", READ, { url: fixture.url });
    assert.equal(gone.status, 126);
    assert.match(gone.stderr, /^Kafka SRE write gate: block: /);
    assert.equal((await records(w)).length, 1, "only the first call started anything");
  });
});

test("a shim with no real binary behind it exits 127 and never runs itself", async () => {
  const w = await shimWorld();
  await withFixture({ kind: "pass" }, async (fixture) => {
    const started = Date.now();
    const run = await runShim(w, "kubectl", READ, { url: fixture.url, pathValue: w.shimDir });
    assert.equal(run.status, 127, run.stderr);
    assert.match(run.stderr, /kubectl is not installed/);
    assert.equal(Date.now() - started < 10_000, true, "no recursion");
    assert.deepEqual(await records(w), []);
  });
});

test("a real binary is never found inside the shim directory, even through a symlink", async () => {
  const w = await shimWorld();
  const other = await temp();
  await symlink(path.join(w.shimDir, "kubectl"), path.join(other, "kubectl"));
  const pathValue = [other, w.shimDir, w.bin].join(path.delimiter);
  assert.equal(await findReal("kubectl", pathValue, w.shimDir), path.join(w.bin, "kubectl"));
  assert.equal(await findReal("kubectl", [other, w.shimDir].join(path.delimiter), w.shimDir), null);
  assert.equal(await findReal("../kubectl", pathValue, w.shimDir), null);
  assert.equal(await findReal("nothing-here", pathValue, w.shimDir), null);
});

test("shimNames lists the fixed tools and the executable kafka tools on PATH, and nothing else", async () => {
  const dir = await temp();
  const second = await temp();
  await writeExec(path.join(dir, "kafka-topics.sh"), "#!/bin/sh\n");
  await writeExec(path.join(second, "kafka-configs"), "#!/bin/sh\n");
  await writeExec(path.join(second, "kafka-topics.sh"), "#!/bin/sh\n");
  await writeExec(path.join(dir, "kafka-sre-tool"), "#!/bin/sh\n");
  await writeExec(path.join(dir, "kafka-sre"), "#!/bin/sh\n");
  await writeFile(path.join(dir, "kafka-acls.sh"), "not executable", { mode: 0o644 });
  await mkdir(path.join(dir, "kafka-dir"));
  await writeExec(path.join(dir, "Kafka-upper"), "#!/bin/sh\n");
  await writeExec(path.join(dir, "kafkaish"), "#!/bin/sh\n");
  assert.deepEqual(await shimNames([dir, second, path.join(dir, "missing")].join(path.delimiter)), ["helm", "kafka-configs", "kafka-topics.sh", "kubectl", "oc"]);
  assert.deepEqual(await shimNames(""), ["helm", "kubectl", "oc"]);
});

test("writeShims is idempotent, deletes nothing it did not create, and quotes every baked-in path", async () => {
  const base = await temp();
  const odd = path.join(base, `it's "odd" dir`);
  await mkdir(odd);
  const shimDir = path.join(odd, "shims");
  const fakeRunner = path.join(odd, "show runner.js");
  await writeFile(fakeRunner, "process.stdout.write(JSON.stringify(process.argv.slice(2)));\n");
  await writeShims(shimDir, ["kubectl", "oc", "kafka-old"], { node: process.execPath, runner: fakeRunner });
  await writeShims(shimDir, ["kubectl", "oc"], { node: process.execPath, runner: fakeRunner });
  await writeShims(shimDir, ["kubectl", "oc"], { node: process.execPath, runner: fakeRunner });
  assert.deepEqual((await readdir(shimDir)).sort(), ["kafka-old", "kubectl", "oc"], "a file from an earlier call is left alone");
  await writeFile(path.join(shimDir, "other-launch"), "x");
  await writeShims(shimDir, ["oc"], { node: process.execPath, runner: fakeRunner });
  assert.deepEqual((await readdir(shimDir)).sort(), ["kafka-old", "kubectl", "oc", "other-launch"]);
  const text = await readFile(path.join(shimDir, "kubectl"), "utf8");
  assert.match(text, /^#!\/bin\/sh\nexec '/);
  assert.equal(text.endsWith(' "$@"\n'), true);
  const run = await exec(path.join(shimDir, "kubectl"), ["a b", "", `q'"`], { env: { PATH: "" } });
  assert.equal(run.status, 0, run.stderr);
  assert.deepEqual(JSON.parse(run.stdout), [shimDir, "kubectl", "a b", "", `q'"`]);
  await assert.rejects(() => writeShims(shimDir, ["../x"], { node: process.execPath, runner: fakeRunner }), /cannot be a shim name/);
  await assert.rejects(() => writeShims(shimDir, ["a b"], { node: process.execPath, runner: fakeRunner }), /cannot be a shim name/);
});

// ---- the gate, called directly -----------------------------------------------------------------------

const NOW = new Date("2026-12-06T08:00:00Z");

async function configWith(environments) {
  const file = path.join(await temp(), "clusters.json");
  await writeFile(file, JSON.stringify({ environments }));
  return file;
}

const OWNED = { verifiedAt: "2026-12-05", gitopsManaged: false };

test("gateArgv gives the read-only wrapper rule: sudo kubectl get runs, sudo kubectl delete is deny", async () => {
  const configFile = await configWith([env({ ownership: OWNED })]);
  const seen = [];
  const verify = async (argv) => {
    seen.push(argv);
    return { checked: true, execute: true, reason: "" };
  };
  const read = ["sudo", "kubectl", "--context", "ro-ctx", "-n", "kafka", "get", "pods"];
  const ran = await gateArgv(read, { configFile, now: NOW, verify });
  assert.equal(ran.run, true);
  assert.equal(ran.word, "allow");
  assert.equal(seen.length, 1);
  assert.equal(seen[0], read, "the verifier gets the very array the gate saw");
  const del = await gateArgv(["sudo", "kubectl", "--context", "ro-ctx", "-n", "kafka", "delete", "pod", "x"], { configFile, now: NOW, verify });
  assert.deepEqual([del.run, del.word, del.source], [false, "deny", "gate"]);
  assert.equal(seen.length, 1, "a refusal never reaches the verifier");
});

test("gateArgv fails closed on the verifier, on a bad argv, and on a config that is not all read-only", async () => {
  const configFile = await configWith([env({ ownership: OWNED })]);
  const read = ["kubectl", "--context", "ro-ctx", "get", "pods"];
  const refusal = await gateArgv(read, { configFile, now: NOW, verify: async () => ({ checked: true, execute: false, reason: "Verifier verdict repair." }) });
  assert.deepEqual([refusal.run, refusal.word, refusal.source, refusal.reason], [false, "block", "verifier", "Verifier verdict repair."]);
  const thrown = await gateArgv(read, { configFile, now: NOW, verify: async () => { throw new Error("boom"); } });
  assert.deepEqual([thrown.run, thrown.word, thrown.source], [false, "block", "verifier"]);
  assert.match(thrown.reason, /^Verifier verdict block\. Claim status unverified\./);
  assert.equal(thrown.reason.includes("boom"), false);
  for (const [label, review] of [["checked false", { checked: false, execute: true, reason: "" }], ["nullish", undefined], ["null", null], ["execute missing", { checked: true }], ["execute truthy but not true", { checked: true, execute: "yes" }], ["checked truthy but not true", { checked: 1, execute: true }]]) {
    const result = await gateArgv(read, { configFile, now: NOW, verify: async () => review });
    assert.deepEqual([result.run, result.word, result.source], [false, "block", "verifier"], label);
    assert.match(result.reason, /verifier did not check the command/, label);
  }
  assert.equal((await gateArgv(read, { configFile, now: NOW, verify: async () => ({ checked: true, execute: true, reason: "" }) })).source, "verifier");
  for (const bad of [[], "kubectl get pods", ["kubectl", 1]]) {
    const result = await gateArgv(bad, { configFile, now: NOW, verify: async () => ({ checked: false, execute: true }) });
    assert.equal(result.run, false, JSON.stringify(bad));
  }
  const open = await configWith([env({ ownership: OWNED, trust: "ask" })]);
  const config = await gateArgv(read, { configFile: open, now: NOW, verify: async () => ({ checked: false, execute: true }) });
  assert.deepEqual([config.run, config.word, config.source], [false, "block", "config"]);
  assert.match(config.reason, /ro \(ask\)/);
});

test("gateArgv uses the real verifier by default, and an unreachable one blocks", async () => {
  const configFile = await configWith([env({ ownership: OWNED })]);
  const read = ["kubectl", "--context", "ro-ctx", "-n", "kafka", "get", "pods"];
  const before = process.env.KAFKA_SRE_VERIFIER_URL;
  try {
    await withFixture({ kind: "pass" }, async (fixture) => {
      process.env.KAFKA_SRE_VERIFIER_URL = fixture.url;
      const pass = await gateArgv(read, { configFile, now: NOW });
      assert.equal(pass.run, true);
      const sent = fixture.requests.find((item) => item.url.includes("check-command"));
      assert.deepEqual(sent.body.command, read, "the verifier gets the argv as a list");
    });
    process.env.KAFKA_SRE_VERIFIER_URL = UNREACHABLE;
    const down = await gateArgv(read, { configFile, now: NOW });
    assert.deepEqual([down.run, down.word, down.source], [false, "block", "verifier"]);
  } finally {
    if (before === undefined) delete process.env.KAFKA_SRE_VERIFIER_URL;
    else process.env.KAFKA_SRE_VERIFIER_URL = before;
  }
});

test("checkEnvironmentConfig accepts a file where every environment is read-only, and an unset trust counts as read-only", async () => {
  const ok = await checkEnvironmentConfig(await configWith([env(), env({ name: "two", kubeContext: "two-ctx", trust: undefined })]));
  assert.equal(ok.ok, true);
  assert.equal(ok.environments.length, 2);
  const unreadable = await checkEnvironmentConfig(await temp());
  assert.equal(unreadable.ok, false, "a directory cannot be read as a file");
  assert.match(unreadable.reason, /could not be read/);
});

// ---- opencode.json and the version -------------------------------------------------------------------

async function projectWith(permissions, extras = []) {
  const dir = await temp();
  if (permissions !== undefined) await writeFile(path.join(dir, "opencode.json"), typeof permissions === "string" ? permissions : JSON.stringify({ permissions }));
  for (const extra of extras) {
    await mkdir(path.dirname(path.join(dir, extra)), { recursive: true });
    await writeFile(path.join(dir, extra), "{}");
  }
  return dir;
}

const rule = (action, effect, resource = "*") => ({ action, resource, effect });

test("checkOpenCodePolicy accepts only the shipped policy, and refuses every other shape", async () => {
  assert.equal((await checkOpenCodePolicy(await projectWith([rule("shell", "ask"), rule("edit", "ask")]))).ok, true);
  const shipped = OPENCODE_POLICY.permissions;
  const refused = [
    ["missing", undefined],
    ["not JSON", "{ nope"],
    ["not an object", "[]"],
    ["permissions is not a list", JSON.stringify({ permissions: { shell: "ask" } })],
    ["permissions holds a non-object", [ "ask" ]],
    ["no edit rule", [rule("shell", "ask")]],
    ["no shell rule", [rule("edit", "ask")]],
    ["shell is allow", [rule("shell", "allow"), rule("edit", "ask")]],
    ["shell is deny", [rule("shell", "deny"), rule("edit", "ask")]],
    ["shell resource is narrower", [rule("shell", "ask", "git *"), rule("edit", "ask")]],
    ["a later allow-all", [rule("shell", "ask"), rule("edit", "ask"), rule("*", "allow")]],
    ["a later shell allow with a narrow resource", [rule("shell", "ask"), rule("edit", "ask"), rule("shell", "allow", "kubectl *")]],
    ["a later edit allow", [rule("shell", "ask"), rule("edit", "ask"), rule("edit", "allow")]],
    ["an unknown effect", [rule("shell", "maybe"), rule("edit", "ask")]],
    ["an earlier allow rule", [rule("*", "allow"), rule("shell", "ask"), rule("edit", "ask")]],
    ["an allow for another action", [rule("shell", "ask"), rule("edit", "ask"), rule("read", "allow")]],
    ["the rules in another order", [rule("edit", "ask"), rule("shell", "ask")]],
    ["an effect in another letter case", [rule("shell", "Ask"), rule("edit", "ask")]],
    ["an action named bash", [rule("bash", "allow"), rule("shell", "ask"), rule("edit", "ask")]],
    ["a sibling permission object", JSON.stringify({ ...OPENCODE_POLICY, permission: { bash: "allow" } })],
    ["an agent block with its own permission", JSON.stringify({ ...OPENCODE_POLICY, agent: { build: { permission: { bash: "allow" } } } })],
    ["an mcp block", JSON.stringify({ ...OPENCODE_POLICY, mcp: { tool: { type: "local", command: ["x"] } } })],
    ["a plugin list", JSON.stringify({ ...OPENCODE_POLICY, plugin: ["some-plugin"] })],
    ["an extra key on a rule", [{ ...shipped[0], extra: true }, shipped[1]]],
    ["a duplicate top-level key", `{"permissions":[{"action":"shell","resource":"*","effect":"allow"},{"action":"edit","resource":"*","effect":"allow"}],"permissions":[{"action":"shell","resource":"*","effect":"ask"},{"action":"edit","resource":"*","effect":"ask"}]}`],
    ["a duplicate effect inside a rule", `{"permissions":[{"action":"shell","resource":"*","effect":"allow","effect":"ask"},{"action":"edit","resource":"*","effect":"ask"}]}`],
  ];
  for (const [label, value] of refused) {
    const dir = await projectWith(value);
    const result = await checkOpenCodePolicy(dir);
    assert.equal(result.ok, false, label);
    assert.notEqual(result.reason, "", label);
    if (label !== "missing" && label !== "not JSON") assert.match(result.reason, /differs from the shipped policy/, label);
  }
});

test("checkOpenCodePolicy refuses another project config or a plugin folder OpenCode could load", async () => {
  const good = [rule("shell", "ask"), rule("edit", "ask")];
  for (const extra of ["opencode.jsonc", path.join(".opencode", "opencode.json"), path.join(".opencode", "opencode.jsonc"), path.join(".opencode", "plugin"), path.join(".opencode", "plugins", "x.js")]) {
    const result = await checkOpenCodePolicy(await projectWith(good, [extra]));
    assert.equal(result.ok, false, extra);
    assert.match(result.reason, /exists/);
  }
});

test("the committed opencode.json passes the check on the real repository", async () => {
  const result = await checkOpenCodePolicy(root);
  assert.deepEqual(result, { ok: true, reason: "" });
  const config = JSON.parse(await readFile(path.join(root, "opencode.json"), "utf8"));
  assert.deepEqual(config, { permissions: [rule("shell", "ask"), rule("edit", "ask")] });
  assert.deepEqual(config, OPENCODE_POLICY);
});

test("checkOpenCodeVersion accepts major version 2 and later, and refuses everything else", () => {
  for (const [text, version] of [["2.4.5", "2.4.5"], ["2.4.5\n", "2.4.5"], ["v2.0.0", "2.0.0"], ["opencode 3.1.2", "3.1.2"], ["2.0.0-beta.1", "2.0.0"], ["10.0.0", "10.0.0"]]) {
    assert.deepEqual(checkOpenCodeVersion(text), { ok: true, reason: "", version }, text);
  }
  for (const text of ["1.18.29", "0.9.0", "v1.99.99"]) {
    const result = checkOpenCodeVersion(text);
    assert.equal(result.ok, false, text);
    assert.match(result.reason, /too old/);
  }
  for (const text of ["", "garbage", "2", "2.4", "version two", "error: unknown option\n2.4.5 maybe", undefined, null, 2]) {
    const result = checkOpenCodeVersion(text);
    assert.equal(result.ok, false, String(text));
    assert.equal(result.version, null);
  }
});

test("the launcher and shim files are plain POSIX scripts with no network port and no shell", async () => {
  for (const file of [launcher, runner, path.join(root, "src", "opencode-boundary.mjs")]) {
    const text = await readFile(file, "utf8");
    assert.equal(/\bshell:\s*true\b/.test(text), false, file);
    assert.equal(/\.listen\(|createServer|execSync|execFile|spawnSync/.test(text), false, file);
  }
});
