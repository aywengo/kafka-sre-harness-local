import assert from "node:assert/strict";
import { mkdtemp, readFile, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { COMMAND, buildPrompt, buildShellLine, launchDig, loadDigConfig, normalizeDigConfig, shellQuote } from "../src/dig.mjs";

const HOME = "/Users/someone";

test("a config names the agent, where to run it, and defaults the rest", () => {
  const config = normalizeDigConfig({ command: "my-agent", directory: "~/projects" }, HOME);
  assert.equal(config.directory, "/Users/someone/projects");
  assert.equal(config.promptVia, "argument");
  assert.equal(config.terminal, "Terminal");
  assert.deepEqual(config.args, []);
  assert.match(config.preface, /do not change anything/);
});

test("a command a shell could read as syntax is refused, so config cannot smuggle one in", () => {
  for (const command of ["", "Prime Agent", "a;rm -rf ~", "$(x)", "-x", "a|b", "a`b`"]) {
    assert.throws(() => normalizeDigConfig({ command }, HOME), /command/);
  }
  assert.throws(() => normalizeDigConfig({ command: "x", promptVia: "stdin" }), /promptVia/);
  assert.throws(() => normalizeDigConfig({ command: "x", terminal: "iTerm" }), /terminal/);
  assert.throws(() => normalizeDigConfig({ command: "x", args: [1] }), /args/);
  assert.equal(normalizeDigConfig({ command: "x", enabled: false }), null);
});

test("a command may be an absolute path, a ./ path, or a bare name, and still not a slash, .., or shell syntax", () => {
  const accepted = ["/opt/homebrew/bin/opencode", "/usr/local/bin/my-agent", "./bin/opencode", "my-agent", "bin/opencode", "OpenCode.exe"];
  for (const command of accepted) {
    assert.equal(COMMAND.test(command), true, command);
    assert.equal(normalizeDigConfig({ command, directory: "/work" }, HOME).command, command);
  }
  const rejected = [
    "", "/", "/opt/homebrew/bin/", "./", "./bin/", "bin/",
    "..", "../bin/opencode", "/../bin/opencode", "foo/../opencode", "foo/../../bin/opencode", "foo/..",
    "-rf", "--flag",
    "my agent", "my\tagent", "my\nagent",
    "a;b", "a|b", "a&b", "a$b", "a`b", "a(b", "a)b", "a<b", "a>b", "a'b", 'a"b', "a\\b", "a*b", "a?b", "a[b", "a]b", "a{b", "a}b", "a!b", "a~b", "a#b",
  ];
  for (const command of rejected) {
    assert.equal(COMMAND.test(command), false, JSON.stringify(command));
    assert.throws(() => normalizeDigConfig({ command }, HOME), /command/, JSON.stringify(command));
  }
});

test("no file means no Dig; a broken file says what is wrong", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "dig-"));
  assert.equal(await loadDigConfig(path.join(dir, "none.json")), null);
  await writeFile(path.join(dir, "bad.json"), "{nope", "utf8");
  await assert.rejects(() => loadDigConfig(path.join(dir, "bad.json")), /not valid JSON/);
});

test("the shell line quotes everything and reads the prompt from a file", () => {
  const config = normalizeDigConfig({ command: "my-agent", directory: "/tmp/it's here", args: ["--model", "a b"] }, HOME);
  const line = buildShellLine(config, "/tmp/p'.md");
  assert.equal(line, `cd '/tmp/it'\\''s here' && my-agent '--model' 'a b' "$(cat '/tmp/p'\\''.md')"`);
  assert.equal(shellQuote("$(x) `y`"), "'$(x) `y`'");
  const clip = buildShellLine({ ...config, promptVia: "clipboard" }, "/tmp/p.md");
  assert.match(clip, /pbcopy < '\/tmp\/p\.md' && echo .*Cmd-V.* && my-agent/);
  assert.equal(clip.includes("$(cat"), false);
});

test("launch writes the prompt privately and opens Terminal with one osascript call", async () => {
  const state = await mkdtemp(path.join(tmpdir(), "dig-state-"));
  const calls = [];
  const config = normalizeDigConfig({ command: "my-agent", directory: "/work" }, HOME);
  const result = await launchDig(config, "# Incident\nbody", {
    stateDir: state, now: new Date("2026-11-25T10:00:00Z"), platform: "darwin",
    execImpl: async (command, args) => { calls.push([command, ...args]); return { stdout: "" }; },
  });
  assert.equal(calls.length, 1);
  assert.equal(calls[0][0], "osascript");
  assert.match(calls[0][2], /tell application "Terminal"/);
  assert.ok(calls[0][2].includes(`cd '/work' && my-agent "$(cat '${result.file}')"`.replaceAll('"', '\\"')));
  assert.ok(result.file.startsWith(path.join(state, "dig")));
  assert.equal(((await stat(result.file)).mode & 0o777), 0o600);
  const prompt = await readFile(result.file, "utf8");
  assert.equal(prompt, buildPrompt(config, "# Incident\nbody"));
  assert.match(prompt, /^You are asked to investigate/);
  // The bundle is in the file, not on the command line.
  assert.equal(calls[0][2].includes("# Incident"), false);
});

test("launch says why when it cannot open Terminal, and refuses off macOS", async () => {
  const state = await mkdtemp(path.join(tmpdir(), "dig-state-"));
  const config = normalizeDigConfig({ command: "x" }, HOME);
  await assert.rejects(() => launchDig(config, "m", { stateDir: state, platform: "linux", execImpl: async () => {} }), /only works on a Mac/);
  await assert.rejects(() => launchDig(config, "m", {
    stateDir: state, platform: "darwin",
    execImpl: async () => { throw Object.assign(new Error("x"), { stderr: "not allowed to send keystrokes\nmore" }); },
  }), /Terminal could not be opened: not allowed to send keystrokes/);
});

test("an agent preset fills in the command, arguments and folder, so the config holds only what differs", async () => {
  const { AGENT_PRESETS, buttonLabel, loadAgentConfig, normalizeAgentConfig } = await import("../src/dig.mjs");
  const claude = normalizeAgentConfig({}, AGENT_PRESETS.claude, { harnessDir: "/repo", preface: "Diagnose first.", home: HOME });
  assert.deepEqual([claude.label, claude.command, claude.args, claude.directory, claude.promptVia, claude.preface], ["Claude", "claude", [], "/repo", "argument", "Diagnose first."]);
  const code = normalizeAgentConfig({ label: "Code", directory: "~/work", args: ["--prompt", "--model", "x"] }, AGENT_PRESETS.opencode, { harnessDir: "/repo", home: HOME });
  const launcher = "/repo/scripts/opencode-safe.mjs";
  assert.deepEqual([code.label, code.command, code.args, code.directory], ["Code", "node", [launcher, "--", "--prompt", "--model", "x"], "/Users/someone/work"], "OpenCode always starts through the launcher, and its own arguments follow --");
  assert.deepEqual(normalizeAgentConfig({}, AGENT_PRESETS.opencode, { harnessDir: "/repo" }).args, [launcher, "--", "--prompt"], "OpenCode takes its prompt with a flag");
  const nightly = normalizeAgentConfig({ command: "opencode-nightly" }, AGENT_PRESETS.opencode, { harnessDir: "/repo" });
  assert.deepEqual([nightly.command, nightly.args], ["node", [launcher, "--opencode-bin", "opencode-nightly", "--", "--prompt"]], "a command names the binary the launcher starts, never one that runs directly");
  assert.throws(() => normalizeAgentConfig({ command: "a; rm -rf /" }, AGENT_PRESETS.opencode, { harnessDir: "/repo" }), /no spaces or shell characters/);
  assert.equal(normalizeAgentConfig({ enabled: false }, AGENT_PRESETS.claude, { harnessDir: "/repo" }), null);
  assert.throws(() => normalizeAgentConfig({ command: "a b" }, AGENT_PRESETS.claude, { harnessDir: "/repo" }), /no spaces or shell characters/);
  assert.throws(() => normalizeAgentConfig([], AGENT_PRESETS.claude), /must be an object/);

  assert.equal(buttonLabel(undefined, "Pi"), "Pi");
  assert.equal(buttonLabel("  Code ", "x"), "Code");
  for (const bad of ["a".repeat(21), "two\nlines", "<b>x</b>"]) assert.throws(() => buttonLabel(bad, "x"), /at most 20/, bad);

  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-agent-"));
  assert.equal(await loadAgentConfig(path.join(dir, "claude.json"), AGENT_PRESETS.claude, { harnessDir: "/repo" }), null, "no file, no button");
  await writeFile(path.join(dir, "claude.json"), "{ nope", "utf8");
  await assert.rejects(() => loadAgentConfig(path.join(dir, "claude.json"), AGENT_PRESETS.claude), /not valid JSON/);
});
