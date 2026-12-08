// Spawns every command printed by kafka-sre help. The example config, --no-llm,
// and a temporary outbox and memory keep the walk offline. Deleting a command
// from the help text fails this test until LOCKED and its walker change together.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { access, chmod, mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const EXAMPLE = "config/clusters.example.json";
const SCHEDULES = "config/schedules.example.json";

const REPORT_HEADINGS = [
  "## What was reported",
  "## Observed",
  "## Findings",
  "## Cited",
  "## Hypothesis",
  "## Not checked",
  "## Model",
];

// The help synopsis, in the order the usage lines introduce each command.
// `memory show` is the bare `memory` command. A later line that repeats a
// command does not add a second walk.
const LOCKED = [
  "triage",
  "health",
  "loops",
  "briefs export",
  "journal",
  "journal timeline",
  "runbooks",
  "tick",
  "clusters",
  "connect",
  "slack",
  "gate",
  "propose",
  "memory",
  "memory brief",
  "memory decisions",
  "memory flag",
  "memory curate",
  "memory accept",
  "memory dismiss",
  "memory lint",
  "memory decision",
  "memory supersede",
  "memory agent",
  "memory notes",
  "memory notes archive",
  "memory notes restore",
  "memory notes promote",
  "dashboard",
];

function commandsFromHelp(text) {
  const commands = [];
  for (const raw of text.split("\n")) {
    if (!raw.startsWith("  ") || raw.startsWith("   ")) continue;
    const line = raw.trim();
    const words = line.split(/\s+/);
    if (words[0] === "memory" && words[1]?.startsWith("[")) {
      const body = line.match(/\[([^\]]+)\]/);
      assert.ok(body, line);
      for (const part of body[1].split("|")) {
        const name = part.trim();
        commands.push(name === "show" ? "memory" : `memory ${name}`);
      }
      continue;
    }
    if (words[0] === "journal" && words[1] === "timeline") {
      commands.push("journal timeline");
      continue;
    }
    if (words[0] === "briefs" && words[1] === "export") {
      commands.push("briefs export");
      continue;
    }
    if (words[0] === "memory" && words[1] === "notes" && words[2] === "archive") {
      for (const action of ["archive", "restore", "promote"]) {
        if (line.includes(action)) commands.push(`memory notes ${action}`);
      }
      continue;
    }
    if (words[0] === "memory" && words[1] && !words[1].startsWith("-") && !words[1].startsWith("[")) {
      commands.push(`memory ${words[1]}`);
      continue;
    }
    commands.push(words[0]);
  }
  const seen = new Set();
  return commands.filter((command) => {
    if (seen.has(command)) return false;
    seen.add(command);
    return true;
  });
}

function assertReportHeadings(stdout) {
  const found = stdout.split("\n").filter((line) => REPORT_HEADINGS.includes(line));
  assert.deepEqual(found, REPORT_HEADINGS);
}

function envFor(ctx) {
  const env = { ...process.env };
  delete env.SLACK_TOKEN;
  delete env.SLACK_WEBHOOK_URL;
  delete env.KAFKA_SRE_MEMORY;
  env.PATH = `${ctx.bin}${path.delimiter}${env.PATH ?? ""}`;
  env.SANITY_CALLS = ctx.calls;
  env.KAFKA_SRE_AUDIT = ctx.audit;
  env.KAFKA_SRE_VERIFIER_URL = "http://127.0.0.1:1";
  env.KAFKA_SRE_VERIFIER_TIMEOUT_MS = "200";
  env.GIT_TERMINAL_PROMPT = "0";
  return env;
}

function spawnCli(args, env, timeoutMs) {
  const child = spawn(process.execPath, ["src/cli.mjs", ...args], { cwd: root, env });
  let stdout = "";
  let stderr = "";
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk) => { stdout += chunk; });
  child.stderr.on("data", (chunk) => { stderr += chunk; });
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`timeout ${args.join(" ")}\n${stdout}\n${stderr}`));
    }, timeoutMs);
    child.on("close", (code) => {
      clearTimeout(timer);
      resolve({ code, stdout, stderr });
    });
  });
}

async function invoke(ctx, args, { timeoutMs = 30000 } = {}) {
  await writeFile(ctx.calls, "");
  const result = await spawnCli(args, envFor(ctx), timeoutMs);
  result.calls = await readFile(ctx.calls, "utf8");
  return result;
}

async function makeContext() {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-sanity-"));
  const bin = path.join(dir, "bin");
  await mkdir(bin);
  await mkdir(path.join(dir, "outbox"));
  await mkdir(path.join(dir, "memory"));
  await mkdir(path.join(dir, "audit"));
  await mkdir(path.join(dir, "empty-runbooks"));
  await mkdir(path.join(dir, "curate-memory"));
  const script = `#!/bin/sh
printf '%s\\n' "$(basename "$0") $*" >> "$SANITY_CALLS"
name=$(basename "$0")
if [ "$name" = "kubectl" ]; then
  printf '%s\\n' '{"apiVersion":"v1","kind":"List","items":[]}'
  exit 0
fi
exit 1
`;
  for (const name of ["kubectl", "gcloud", "oc", "helm"]) {
    const file = path.join(bin, name);
    await writeFile(file, script);
    await chmod(file, 0o755);
  }
  return {
    dir,
    bin,
    calls: path.join(dir, "calls.log"),
    outbox: path.join(dir, "outbox"),
    memory: path.join(dir, "memory"),
    audit: path.join(dir, "audit"),
    emptyRunbooks: path.join(dir, "empty-runbooks"),
    curateMemory: path.join(dir, "curate-memory"),
    state: path.join(dir, "schedules.json"),
    loopState: path.join(dir, "loops.json"),
    lock: path.join(dir, "loop.lock"),
    decisionId: "",
  };
}

function noteId(stdout) {
  const found = /^([0-9a-f]{10})  /m.exec(stdout);
  assert.ok(found, stdout);
  return found[1];
}

async function absent(file) {
  await assert.rejects(() => access(file), (error) => error.code === "ENOENT");
}

const walkers = new Map([
  ["triage", async (ctx) => {
    const result = await invoke(ctx, [
      "triage", "--file", "incidents/example-lag.json", "--config", EXAMPLE,
      "--no-llm", "--outbox", ctx.outbox, "--memory", ctx.memory, "--lock", ctx.lock,
    ]);
    assert.equal(result.code, 0, result.stderr);
    assertReportHeadings(result.stdout);
    assert.match(result.stdout, /Cluster read: fixture/);
    assert.match(result.stdout, /Consumer lag was not read\. This harness does not run kafka-consumer-groups\./);
    assert.doesNotMatch(result.stdout, /lag(?:uage)?\s*(?:of|is|=|:)\s*\d+/i);
    assert.equal(result.stdout.includes("SHOULD_NOT_APPEAR"), false);
    assert.equal(result.calls, "");
  }],
  ["health", async (ctx) => {
    const result = await invoke(ctx, [
      "health", "--cluster", "demo", "--config", EXAMPLE, "--deliver", "local",
      "--no-llm", "--max-retries", "0", "--outbox", ctx.outbox, "--memory", ctx.memory, "--lock", ctx.lock,
    ]);
    assert.equal(result.code, 0, result.stderr);
    assertReportHeadings(result.stdout);
    assert.match(result.calls, /^kubectl /m);
  }],
  ["loops", async (ctx) => {
    const result = await invoke(ctx, [
      "loops", "--schedules", SCHEDULES, "--config", EXAMPLE,
      "--state", ctx.state, "--loop-state", ctx.loopState,
    ]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /demo-health/);
    assert.equal(result.calls, "");
  }],
  ["briefs export", async (ctx) => {
    const result = await invoke(ctx, [
      "briefs", "export", "--outbox", ctx.outbox, "--state", ctx.state, "--memory", ctx.memory,
    ]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /\(no briefings are kept\)/);
  }],
  ["journal", async (ctx) => {
    const result = await invoke(ctx, [
      "journal", "--day", "2026-12-08", "--no-llm", "--config", EXAMPLE,
      "--outbox", ctx.outbox, "--memory", ctx.memory,
    ]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /journal/);
  }],
  ["journal timeline", async (ctx) => {
    const result = await invoke(ctx, [
      "journal", "timeline", "--since", "6h", "--memory", ctx.memory, "--outbox", ctx.outbox,
    ]);
    assert.equal(result.code, 0, result.stderr);
    assert.equal(result.calls, "");
    assert.doesNotMatch(`${result.stdout}\n${result.stderr}`, /Cluster read:/);
  }],
  ["runbooks", async (ctx) => {
    const result = await invoke(ctx, [
      "runbooks", "--dir", ctx.emptyRunbooks, "--examples", "examples/runbooks",
    ]);
    assert.equal(result.code, 0, result.stderr);
    assert.notEqual(result.stdout.trim(), "");
    assert.doesNotMatch(result.stdout, /\(no runbooks\)/);
    assert.equal(result.calls, "");
  }],
  ["tick", async (ctx) => {
    const result = await invoke(ctx, [
      "tick", "--schedules", SCHEDULES, "--config", EXAMPLE, "--state", ctx.state,
      "--loop-state", ctx.loopState, "--no-llm", "--max-retries", "0",
      "--outbox", ctx.outbox, "--memory", ctx.memory, "--lock", ctx.lock,
    ], { timeoutMs: 60000 });
    assert.ok(result.code === 0 || result.code === 1, result.stderr);
    assert.match(result.calls, /^kubectl /m);
  }],
  ["clusters", async (ctx) => {
    const result = await invoke(ctx, ["clusters", "--config", EXAMPLE]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /^lab\t/m);
    assert.match(result.stdout, /^demo\t/m);
    assert.match(result.stdout, /^prod\t/m);
  }],
  ["connect", async (ctx) => {
    // The example file's prod command is not installed. The walk keeps every
    // other field and points connect at a process argv, including text a shell
    // would expand.
    const example = JSON.parse(await readFile(path.join(root, EXAMPLE), "utf8"));
    const prod = example.environments.find((item) => item.name === "prod");
    const probe = path.join(ctx.dir, "argv-probe.mjs");
    const recorded = path.join(ctx.dir, "connect-argv.json");
    const sideEffect = path.join(ctx.dir, "shell-touched");
    const literal = `$(touch ${sideEffect})`;
    await writeFile(probe, [
      "import { writeFileSync } from 'node:fs';",
      "writeFileSync(process.argv[2], JSON.stringify(process.argv.slice(3)));",
      "",
    ].join("\n"));
    prod.connect = {
      command: process.execPath,
      args: [probe, recorded, "star-*", "a;b", literal],
    };
    const configPath = path.join(ctx.dir, "clusters.json");
    await writeFile(configPath, JSON.stringify(example));
    const result = await invoke(ctx, [
      "connect", "--cluster", "prod", "--config", configPath, "--lock", ctx.lock,
    ]);
    assert.equal(result.code, 0, result.stderr);
    assert.deepEqual(JSON.parse(await readFile(recorded, "utf8")), ["star-*", "a;b", literal]);
    await absent(sideEffect);
  }],
  ["slack", async (ctx) => {
    const result = await invoke(ctx, [
      "slack", "--config", EXAMPLE, "--slack-config", path.join(ctx.dir, "no-slack.json"),
      "--state", path.join(ctx.dir, "slack-state.json"), "--no-llm", "--outbox", ctx.outbox,
    ]);
    assert.equal(result.code, 1);
    assert.match(result.stderr, /Slack has no source: set SLACK_TOKEN, or create config\/slack\.json/);
    await absent(path.join(ctx.dir, "slack-state.json"));
  }],
  ["gate", async (ctx) => {
    const result = await invoke(ctx, [
      "gate", "--config", EXAMPLE, "--",
      "kubectl", "--context", "kind-lab", "-n", "kafka", "delete", "pod", "lab-broker-0",
    ]);
    assert.match(result.stdout, /^(allow|ask|deny|redirect|block):/);
    const word = result.stdout.split(":")[0];
    assert.equal(result.code, word === "allow" ? 0 : 1);
    assert.equal(result.calls, "");
  }],
  ["propose", async (ctx) => {
    const result = await invoke(ctx, [
      "propose", "--cluster", "demo", "--file", path.join(ctx.dir, "missing-proposed.yaml"),
      "--config", EXAMPLE, "--outbox", ctx.outbox, "--memory", ctx.memory,
    ]);
    assert.equal(result.code, 1, result.stdout);
    assert.match(result.stderr, /--file could not be read/);
  }],
  ["memory", async (ctx) => {
    const result = await invoke(ctx, ["memory", "--memory", ctx.memory]);
    assert.equal(result.code, 0, result.stderr);
  }],
  ["memory brief", async (ctx) => {
    const temp = path.join(ctx.dir, "brief-temp");
    const other = path.join(ctx.dir, "brief-other");
    await mkdir(temp);
    await mkdir(other);
    const marker = "SANITY-TEMP-MARKER-35";
    const poison = "SANITY-OTHER-MARKER-35";
    const planted = await invoke(ctx, ["memory", "agent", "--add", marker, "--memory", temp]);
    assert.equal(planted.code, 0, planted.stderr);
    const otherNote = await invoke(ctx, ["memory", "agent", "--add", poison, "--memory", other]);
    assert.equal(otherNote.code, 0, otherNote.stderr);
    const result = await invoke(ctx, ["memory", "brief", "--all-envs", "--memory", temp]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /SANITY-TEMP-MARKER-35/);
    assert.equal(result.stdout.includes(poison), false);
    const swapped = await invoke(ctx, ["memory", "brief", "--all-envs", "--memory", other]);
    assert.equal(swapped.code, 0, swapped.stderr);
    assert.match(swapped.stdout, /SANITY-OTHER-MARKER-35/);
    assert.equal(swapped.stdout.includes(marker), false);
  }],
  ["memory decisions", async (ctx) => {
    const result = await invoke(ctx, ["memory", "decisions", "--memory", ctx.memory]);
    assert.equal(result.code, 0, result.stderr);
  }],
  ["memory flag", async (ctx) => {
    const result = await invoke(ctx, [
      "memory", "flag", "--kind", "gap", "--title", "sanity gap", "--detail", "offline walk",
      "--memory", ctx.memory,
    ]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /gap: sanity gap/);
  }],
  ["memory curate", async (ctx) => {
    const result = await invoke(ctx, ["memory", "curate", "--no-llm", "--memory", ctx.curateMemory]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stderr, /memory: no open flags/);
  }],
  ["memory accept", async (ctx) => {
    const result = await invoke(ctx, ["memory", "accept", "--memory", ctx.memory]);
    assert.equal(result.code, 1);
    assert.match(result.stderr, /memory accept needs a proposal id/);
  }],
  ["memory dismiss", async (ctx) => {
    const result = await invoke(ctx, ["memory", "dismiss", "--memory", ctx.memory]);
    assert.equal(result.code, 1);
    assert.match(result.stderr, /memory dismiss needs a flag or proposal id/);
  }],
  ["memory lint", async (ctx) => {
    const result = await invoke(ctx, ["memory", "lint", "--memory", ctx.curateMemory], { timeoutMs: 60000 });
    assert.ok(result.code === 0 || result.code === 2, `${result.code}\n${result.stdout}\n${result.stderr}`);
    assert.equal(result.calls, "");
    if (result.code === 0) assert.match(result.stdout, /nothing to check/);
    if (result.code === 2) assert.match(result.stdout, /unreachable/);
  }],
  ["memory decision", async (ctx) => {
    const result = await invoke(ctx, [
      "memory", "decision", "--topic", "infra", "--title", "sanity decision",
      "--decision", "Keep the walk offline.", "--because", "The sanity test must not touch a cluster.",
      "--environment", "demo", "--memory", ctx.memory,
    ]);
    assert.equal(result.code, 0, result.stderr);
    const found = /^(DEC-\d{4}-\d+)\s/.exec(result.stdout);
    assert.ok(found, result.stdout);
    ctx.decisionId = found[1];
  }],
  ["memory supersede", async (ctx) => {
    assert.ok(ctx.decisionId, "memory decision did not record an id");
    const result = await invoke(ctx, [
      "memory", "supersede", ctx.decisionId, "--decision", "Still offline.",
      "--because", "The walk stays local.", "--memory", ctx.memory,
    ]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, new RegExp(`supersedes ${ctx.decisionId}`));
  }],
  ["memory agent", async (ctx) => {
    const result = await invoke(ctx, [
      "memory", "agent", "--add", "sanity agent note", "--days", "2", "--memory", ctx.memory,
    ]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /agent: written/);
  }],
  ["memory notes", async (ctx) => {
    const result = await invoke(ctx, ["memory", "notes", "--memory", ctx.memory]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /sanity agent note/);
  }],
  ["memory notes archive", async (ctx) => {
    const dir = path.join(ctx.dir, "notes-archive");
    await mkdir(dir);
    const added = await invoke(ctx, ["memory", "agent", "--add", "archive this note", "--memory", dir]);
    assert.equal(added.code, 0, added.stderr);
    const listed = await invoke(ctx, ["memory", "notes", "--memory", dir]);
    const id = noteId(listed.stdout);
    const result = await invoke(ctx, ["memory", "notes", "archive", id, "--reason", "sanity", "--memory", dir]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, new RegExp(`^archived ${id}$`, "m"));
  }],
  ["memory notes restore", async (ctx) => {
    const dir = path.join(ctx.dir, "notes-restore");
    await mkdir(dir);
    const added = await invoke(ctx, ["memory", "agent", "--add", "restore this note", "--memory", dir]);
    assert.equal(added.code, 0, added.stderr);
    const listed = await invoke(ctx, ["memory", "notes", "--memory", dir]);
    const id = noteId(listed.stdout);
    const archived = await invoke(ctx, ["memory", "notes", "archive", id, "--memory", dir]);
    assert.equal(archived.code, 0, archived.stderr);
    const result = await invoke(ctx, ["memory", "notes", "restore", id, "--memory", dir]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, new RegExp(`^restored ${id}, with no end date$`, "m"));
  }],
  ["memory notes promote", async (ctx) => {
    const dir = path.join(ctx.dir, "notes-promote");
    await mkdir(dir);
    const added = await invoke(ctx, ["memory", "agent", "--add", "Promote this note into a decision.", "--memory", dir]);
    assert.equal(added.code, 0, added.stderr);
    const listed = await invoke(ctx, ["memory", "notes", "--memory", dir]);
    const id = noteId(listed.stdout);
    const result = await invoke(ctx, [
      "memory", "notes", "promote", id, "--to", "decision", "--topic", "operations",
      "--because", "The sanity walk recorded it.", "--memory", dir,
    ]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, new RegExp(`^promoted ${id} to decision:`));
  }],
  ["dashboard", async (ctx) => {
    await writeFile(ctx.calls, "");
    const child = spawn(process.execPath, [
      "src/cli.mjs", "dashboard", "--port", "0", "--config", EXAMPLE,
      "--memory", ctx.memory, "--outbox", ctx.outbox,
      "--state", path.join(ctx.dir, "dash-state.json"),
      "--lock", path.join(ctx.dir, "dash.lock"),
    ], { cwd: root, env: envFor(ctx), stdio: ["ignore", "pipe", "pipe"] });
    let stderr = "";
    let stdout = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    let settled = false;
    try {
      await new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          if (settled) return;
          settled = true;
          reject(new Error(`dashboard did not listen\n${stderr}\n${stdout}`));
        }, 20000);
        const finish = (error) => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          if (error) reject(error);
          else resolve();
        };
        child.stderr.on("data", (chunk) => {
          stderr += chunk;
          if (stderr.includes("dashboard: http://127.0.0.1:")) finish();
        });
        child.once("exit", (code) => {
          finish(new Error(`dashboard exited ${code} before listening\n${stderr}\n${stdout}`));
        });
      });
    } finally {
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGTERM");
      await new Promise((resolve) => {
        if (child.exitCode !== null || child.signalCode !== null) {
          resolve();
          return;
        }
        const timer = setTimeout(() => {
          child.kill("SIGKILL");
          resolve();
        }, 4000);
        child.once("close", () => {
          clearTimeout(timer);
          resolve();
        });
      });
    }
    assert.match(stderr, /dashboard: http:\/\/127\.0\.0\.1:\d+\//);
  }],
]);

test("help walks every command offline", { timeout: 180000 }, async () => {
  assert.deepEqual([...walkers.keys()], LOCKED);
  const ctx = await makeContext();
  const bare = await invoke(ctx, []);
  const named = await invoke(ctx, ["help"]);
  assert.equal(bare.code, 0, bare.stderr);
  assert.equal(named.code, 0, named.stderr);
  const parsed = commandsFromHelp(bare.stdout);
  assert.deepEqual(commandsFromHelp(named.stdout), parsed);
  assert.deepEqual(parsed, LOCKED);
  for (const command of LOCKED) await walkers.get(command)(ctx);
});
