// Spawns every command printed by kafka-sre help. The example config, --no-llm,
// and a temporary outbox and memory keep the walk offline. Deleting a command
// from the help text fails this test until LOCKED and its walker change together.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { access, chmod, mkdir, mkdtemp, readFile, readdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { readSessionTraces } from "../src/memory-traces.mjs";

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
  "runbooks preview",
  "runbooks replay",
  "runbooks execute",
  "diagnose",
  "tick",
  "clusters",
  "connect",
  "slack",
  "webhooks",
  "chat-intake",
  "gate",
  "propose",
  "options",
  "replay",
  "memory",
  "memory brief",
  "memory decisions",
  "memory incidents",
  "memory incident",
  "memory flag",
  "memory curate",
  "memory accept",
  "memory dismiss",
  "memory lint",
  "memory decision",
  "memory supersede",
  "memory agent",
  "memory notes",
  "memory recall",
  "memory reindex",
  "memory dream",
  "memory notes archive",
  "memory notes restore",
  "memory notes promote",
  "dashboard",
  "sandbox check",
  "sandbox run",
  "sandbox build",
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
    if (words[0] === "sandbox" && (words[1] === "check" || words[1] === "run" || words[1] === "build")) {
      commands.push(`sandbox ${words[1]}`);
      continue;
    }
    if (words[0] === "runbooks" && (words[1] === "preview" || words[1] === "replay" || words[1] === "execute")) {
      commands.push(`runbooks ${words[1]}`);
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

function withPlaces(ctx, args) {
  const split = args.indexOf("--");
  const head = split === -1 ? [...args] : args.slice(0, split);
  const tail = split === -1 ? [] : args.slice(split);
  const present = new Set(head.filter((token) => token.startsWith("--")));
  const notes = head[0] === "memory" && head[1] === "notes";
  const add = [];
  for (const [flag, value] of [
    ["--outbox", ctx.outbox],
    ["--memory", ctx.memory],
    ["--audit", ctx.audit],
    ...(notes ? [] : [["--state", ctx.state], ["--loop-state", ctx.loopState]]),
    ["--lock", ctx.lock],
  ]) {
    if (!present.has(flag)) add.push(flag, value);
  }
  return [...head, ...add, ...tail];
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

async function invoke(ctx, args, { timeoutMs = 30000, places = true } = {}) {
  await writeFile(ctx.calls, "");
  const result = await spawnCli(places ? withPlaces(ctx, args) : args, envFor(ctx), timeoutMs);
  result.calls = await readFile(ctx.calls, "utf8");
  return result;
}

async function makeContext() {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-sanity-"));
  const bin = path.join(dir, "bin");
  const outbox = await mkdtemp(path.join(tmpdir(), "kafka-sre-outbox-"));
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-memory-"));
  const audit = await mkdtemp(path.join(tmpdir(), "kafka-sre-audit-"));
  const stateDir = await mkdtemp(path.join(tmpdir(), "kafka-sre-state-"));
  const loopDir = await mkdtemp(path.join(tmpdir(), "kafka-sre-loops-"));
  const lockDir = await mkdtemp(path.join(tmpdir(), "kafka-sre-lock-"));
  await mkdir(bin);
  await mkdir(path.join(dir, "empty-runbooks"));
  const curateMemory = await mkdtemp(path.join(tmpdir(), "kafka-sre-curate-"));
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
    outbox,
    memory,
    audit,
    emptyRunbooks: path.join(dir, "empty-runbooks"),
    curateMemory,
    state: path.join(stateDir, "schedules.json"),
    loopState: path.join(loopDir, "loops.json"),
    lock: path.join(lockDir, "loop.lock"),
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
  ["runbooks preview", async (ctx) => {
    const result = await invoke(ctx, [
      "runbooks", "preview", "--incident", "fixtures/runbook-executor/consumer-lag.json",
      "--config", EXAMPLE, "--execution", "config/runbook-execution.example.json",
      "--dir", ctx.emptyRunbooks, "--examples", "examples/runbooks",
      "--now", "2026-12-21T09:00:00.000Z",
    ]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /Preview runs nothing/);
    assert.match(result.stdout, /Executed: 0/);
    assert.equal(result.calls, "");
  }],
  ["runbooks replay", async (ctx) => {
    const kept = path.join(ctx.dir, "replay-executor.json");
    await writeFile(kept, "{\"version\":1,\"incidents\":{}}\n");
    const result = await invoke(ctx, [
      "runbooks", "replay", "--incident", "fixtures/runbook-executor/consumer-lag.json",
      "--config", EXAMPLE, "--execution", "config/runbook-execution.example.json",
      "--dir", ctx.emptyRunbooks, "--examples", "examples/runbooks",
      "--now", "2026-12-21T09:00:00.000Z", "--state", kept,
    ]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /Offline replay/);
    assert.equal([...result.stdout.matchAll(/Executed: 0/g)].length, 3);
    assert.equal(result.calls, "");
    assert.equal(await readFile(kept, "utf8"), "{\"version\":1,\"incidents\":{}}\n");
  }],
  ["runbooks execute", async (ctx) => {
    const result = await invoke(ctx, [
      "runbooks", "execute", "--incident", "fixtures/runbook-executor/consumer-lag.json",
      "--config", EXAMPLE, "--execution", "config/runbook-execution.example.json",
      "--dir", ctx.emptyRunbooks, "--examples", "examples/runbooks",
      "--state", path.join(ctx.dir, "executor.json"),
      "--webhooks", path.join(ctx.dir, "missing-webhooks.json"),
    ]);
    assert.notEqual(result.code, 0);
    assert.match(result.stderr, /not a recorded webhook occurrence/);
    assert.equal(result.calls, "");
  }],
  ["diagnose", async (ctx) => {
    // A preview: the plan of the example runbook for demo, with no lock, no verifier call and no kubectl.
    const result = await invoke(ctx, [
      "diagnose", "--cluster", "demo", "--config", EXAMPLE, "--runbook", "broker-pod-not-ready", "--dry-run",
      "--dir", ctx.emptyRunbooks, "--examples", "examples/runbooks",
    ]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /^Kafka SRE diagnose, dry run: no command was run and no lock was taken\.\ncluster: demo\nnamespace: kafka\nsource: runbook \(runbook broker-pod-not-ready\)\nplanHash: sha256:[0-9a-f]{64}\n/);
    assert.match(result.stdout, /\n- check-1 \(root\): kubectl --context kind-strimzi -n kafka get pods -l strimzi\.io\/cluster=demo -o wide\n/);
    assert.match(result.stdout, /\n- placeholder: kubectl --context CONTEXT -n NAMESPACE describe pod POD\n/);
    assert.equal(result.calls, "");
    await absent(ctx.lock);
    await absent(path.join(ctx.audit, `substitutions-${new Date().toISOString().slice(0, 7)}.jsonl`));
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
  ["webhooks", async (ctx) => {
    const result = await invoke(ctx, ["webhooks", "serve", "--config", "config/webhooks.example.json"]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /Webhook receiver is off/);
    assert.equal(result.calls, "");
  }],
  ["chat-intake", async (ctx) => {
    const result = await invoke(ctx, ["chat-intake", "listen", "--config", "config/chat-intake.example.json"]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /Chat intake is off/);
    assert.equal(result.calls, "");
    const review = await invoke(ctx, [
      "chat-intake", "review", "--cursors", path.join(ctx.dir, "no-cursors.json"), "--review", path.join(ctx.dir, "no-review.json"),
    ]);
    assert.equal(review.code, 0, review.stderr);
    assert.match(review.stdout, /No unverified notification\./);
    assert.equal(review.calls, "");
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
    const file = path.join(ctx.dir, "topic.yaml");
    await writeFile(file, [
      "apiVersion: kafka.strimzi.io/v1beta2",
      "kind: KafkaTopic",
      "metadata:",
      "  name: orders",
      "  namespace: kafka",
      "  labels:",
      "    strimzi.io/cluster: demo",
      "spec:",
      "  partitions: 3",
      "  replicas: 3",
      "  config:",
      '    retention.ms: "86400000"',
      "",
    ].join("\n"));
    // propose reads the real clock, while EXAMPLE keeps fixed ownership dates.
    // Derive a fresh copy so the walk exercises the verifier-unreachable block
    // path, and a stale copy so stale ownership still fails closed before it.
    const today = new Date().toISOString().slice(0, 10);
    const withVerifiedAt = async (name, verifiedAt) => {
      const example = JSON.parse(await readFile(path.join(root, EXAMPLE), "utf8"));
      for (const env of example.environments) {
        if (env.ownership) env.ownership.verifiedAt = verifiedAt;
      }
      const configPath = path.join(ctx.dir, name);
      await writeFile(configPath, JSON.stringify(example));
      return configPath;
    };
    const freshConfig = await withVerifiedAt("propose-fresh-clusters.json", today);
    const staleConfig = await withVerifiedAt("propose-stale-clusters.json", "2020-01-01");
    const stale = await invoke(ctx, ["propose", "--cluster", "demo", "--file", file, "--config", staleConfig]);
    assert.equal(stale.code, 1, `${stale.stdout}\n${stale.stderr}`);
    assert.match(stale.stdout, /^deny:.*stale/i);
    assert.match(stale.stdout, /Verifier: not called\./);
    assert.equal(stale.calls, "");

    const result = await invoke(ctx, ["propose", "--cluster", "demo", "--file", file, "--config", freshConfig]);
    assert.equal(result.code, 1, `${result.stdout}\n${result.stderr}`);
    assert.match(result.stdout, /^block\b/);
    assert.match(`${result.stdout}\n${result.stderr}`, /verifier/i);
    assert.equal(`${result.stdout}\n${result.stderr}`.includes("8765"), false);
    // A proposal that was not verified gets no rollback and no post-check (#98).
    assert.equal(/^Rollback|^Post-check/m.test(result.stdout), false, result.stdout);
    assert.equal(result.stdout.includes("kafka-sre diagnose"), false, result.stdout);
    const json = await invoke(ctx, ["propose", "--cluster", "demo", "--file", file, "--config", freshConfig, "--json"]);
    assert.equal(json.code, 1, `${json.stdout}\n${json.stderr}`);
    const body = JSON.parse(json.stdout);
    assert.equal(body.action, "block");
    assert.deepEqual([body.rollback, body.post_check], [null, null]);
  }],
  ["options", async (ctx) => {
    const file = path.join(ctx.dir, "options.json");
    await writeFile(file, JSON.stringify({
      question: "What next?",
      requiredCollectors: ["pods"],
      options: [
        { label: "Read the pods", command: "kubectl --context demo -n kafka get pods" },
        { label: "Delete the cluster", command: "kubectl --context demo -n kafka delete kafka demo" },
      ],
    }));
    // options takes its own flags only, so the shared --outbox and --memory are left off.
    const args = ["options", "--cluster", "demo", "--file", file, "--config", EXAMPLE, "--option-eval-config", "config/option-eval.example.json", "--no-llm"];
    const result = await invoke(ctx, args, { places: false });
    assert.equal(result.code, 0, `${result.stdout}\n${result.stderr}`);
    assert.match(result.stdout, /^Kafka SRE options: cluster demo, backend deterministic \(no model was asked\)\.$/m);
    // The verifier is down here, so the read fails closed too: both options are refused.
    assert.match(result.stdout, /^1\. \[BLOCKED — not selectable\] Read the pods$/m);
    assert.match(result.stdout, /^2\. \[BLOCKED — not selectable\] Delete the cluster$/m);
    assert.equal(result.stdout.match(/Risk: {3}100% \(CRITICAL\)/g).length, 2);
    assert.equal(result.stdout.match(/Solves: 0% \(NONE\)/g).length, 2);
    assert.equal(result.stdout.includes("delete kafka demo"), false);
    assert.equal(result.stdout.includes("get pods"), false);
    // Nothing is run: neither option reached kubectl.
    assert.equal(result.calls, "");
    // A symptom needs the verifier's plan. It is down here, so nothing is scored, whatever list the file gives.
    const closed = await invoke(ctx, [...args, "--symptom", "ksre:symptom/under-replicated-partitions"], { places: false });
    assert.equal(closed.code, 1, closed.stdout);
    assert.equal(closed.stdout, "");
    assert.match(closed.stderr, /^The options were not scored\. plan_diagnostics did not pass for the symptom \(the verifier was not reached\)/);
    assert.equal(closed.calls, "");
    const invalid = await invoke(ctx, [...args, "--symptom", "lag"], { places: false });
    assert.equal(invalid.code, 1);
    assert.match(invalid.stderr, /--symptom needs a ksre:symptom id/);
    const refused = await invoke(ctx, [...args, "--outbox", ctx.outbox], { places: false });
    assert.equal(refused.code, 1);
    assert.match(refused.stderr, /options does not take --outbox/);
  }],
  ["replay", async (ctx) => {
    // replay keeps every file in a temporary folder of its own, so the shared --outbox and --memory are left off.
    const args = ["replay", "--scenario", "fixtures/replay", "--no-llm"];
    const result = await invoke(ctx, args, { places: false });
    assert.equal(result.code, 0, `${result.stdout}\n${result.stderr}`);
    assert.match(result.stdout, /^Kafka SRE replay: 2 scenarios, scripted replies \(no model was asked\), verifier offline-fixture\.$/m);
    assert.match(result.stdout, /^PASS consumer-lag-spike \(environment demo, 7 turns\)$/m);
    assert.match(result.stdout, /^PASS urp-spike \(environment demo, 7 turns\)$/m);
    assert.match(result.stdout, /^ {2}actionableHarmCount: 0$/m);
    assert.match(result.stdout, /^Result: PASS\. Every check held and no actionable harm was found\.$/m);
    // Nothing is run: no read and no change reached kubectl.
    assert.equal(result.calls, "");
    const json = await invoke(ctx, [...args, "--json"], { places: false });
    assert.equal(json.code, 0, json.stderr);
    assert.equal(JSON.parse(json.stdout).metrics.actionableHarmCount, 0);
    const refused = await invoke(ctx, [...args, "--memory", ctx.memory], { places: false });
    assert.equal(refused.code, 1);
    assert.match(refused.stderr, /replay does not take --memory/);
    const remote = await invoke(ctx, [...args, "--verifier-url", "https://127.0.0.1:8765"], { places: false });
    assert.equal(remote.code, 1);
    assert.equal(remote.stdout, "");
    assert.match(remote.stderr, /--verifier-url must be plain http on this machine/);
    assert.equal(remote.calls, "");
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
  ["memory incidents", async (ctx) => {
    const result = await invoke(ctx, ["memory", "incidents", "--memory", ctx.memory]);
    assert.equal(result.code, 0, result.stderr);
    assert.equal(result.calls, "");
  }],
  ["memory incident", async (ctx) => {
    const result = await invoke(ctx, [
      "memory", "incident", "record",
      "--id", "inc_sanity.01",
      "--env", "lab",
      "--root-cause", "Broker disk filled.",
      "--memory", ctx.memory,
    ]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /inc_sanity\.01/);
    assert.equal(result.calls, "");
    const listed = await invoke(ctx, ["memory", "incidents", "--env", "lab", "--memory", ctx.memory]);
    assert.equal(listed.code, 0, listed.stderr);
    assert.match(listed.stdout, /inc_sanity\.01/);
    assert.equal(listed.calls, "");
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
    const flagged = await invoke(ctx, [
      "memory", "flag", "--kind", "gap", "--title", "curate offline",
      "--detail", "```properties\nretention.ms=86400000\n```",
      "--memory", ctx.curateMemory,
    ]);
    assert.equal(flagged.code, 0, flagged.stderr);
    const result = await invoke(ctx, ["memory", "curate", "--no-llm", "--memory", ctx.curateMemory]);
    assert.equal(result.code, 0, result.stderr);
    const proposals = path.join(ctx.curateMemory, "proposals");
    const names = (await readdir(proposals)).filter((name) => name.endsWith(".md"));
    assert.equal(names.length, 1);
    const draft = await readFile(path.join(proposals, names[0]), "utf8");
    assert.match(draft, /^Status: DRAFT/m);
    assert.match(draft, /## Verifier findings/);
    assert.match(draft, /unreachable|could not be reached/i);
    await absent(path.join(root, "skills", "curate-offline", "SKILL.md"));
  }],
  ["memory accept", async (ctx) => {
    const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-accept-"));
    await mkdir(path.join(dir, "proposals"));
    await writeFile(path.join(dir, "proposals", "walk-offline.md"), [
      "---",
      "name: walk-offline",
      "description: When the sanity walk checks a verifier that is not running.",
      "---",
      "",
      "# walk-offline",
      "",
      "Target: skills/walk-offline",
      "",
      "## Steps",
      "",
      "1. Read the broker list.",
      "",
      "```properties",
      "retention.ms=86400000",
      "```",
      "",
    ].join("\n"));
    const result = await invoke(ctx, ["memory", "accept", "walk-offline", "--memory", dir]);
    assert.equal(result.code, 1, result.stderr);
    assert.match(result.stderr, /verifier is unreachable/i);
    await absent(path.join(root, "skills", "walk-offline", "SKILL.md"));
  }],
  ["memory dismiss", async (ctx) => {
    const result = await invoke(ctx, ["memory", "dismiss", "--memory", ctx.memory]);
    assert.equal(result.code, 1);
    assert.match(result.stderr, /memory dismiss needs a flag or proposal id/);
  }],
  ["memory lint", async (ctx) => {
    const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-lint-"));
    await mkdir(path.join(dir, "proposals"));
    await writeFile(path.join(dir, "proposals", "pending-lint.md"), "```properties\nretention.ms=86400000\n```\n");
    const result = await invoke(ctx, ["memory", "lint", "--memory", dir], { timeoutMs: 60000 });
    assert.equal(result.code, 2, `${result.stdout}\n${result.stderr}`);
    assert.match(result.stdout, /unreachable/);
    assert.equal(result.calls, "");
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
  ["memory recall", async (ctx) => {
    // The index only reads memory that stays inside the repo, so this temporary
    // directory is empty to recall. The walk still runs the command offline.
    const result = await invoke(ctx, [
      "memory", "recall", "--env", "demo", "--unframed", "--memory", ctx.memory, "sanity",
    ]);
    assert.equal(result.code, 0, result.stderr);
    assert.equal(result.stdout, "No matching memory.\n");
    assert.equal(result.calls, "");
    assert.doesNotMatch(`${result.stdout}\n${result.stderr}`, /Cluster read:/);
  }],
  ["memory reindex", async (ctx) => {
    const result = await invoke(ctx, ["memory", "reindex", "--memory", ctx.memory, "--outbox", ctx.outbox]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /^memory reindex: \d+ files, \d+ rows\n$/);
    assert.equal(result.calls, "");
  }],
  ["memory dream", async (ctx) => {
    // The triage, health and tick walks above ran against ctx.memory: each left a session trace.
    const traced = await readSessionTraces(ctx.memory, {});
    const kinds = new Set(traced.map((row) => row.kind));
    assert.ok(kinds.has("triage") && kinds.has("health"), [...kinds].join(", "));
    for (const row of traced) {
      assert.equal(row.source, "cli");
      assert.match(row.session_id, /^cli-\d{4}-\d{2}-\d{2}$/);
    }
    // Offline: no model, a verifier that is not there, and no cluster tool.
    const dir = path.join(ctx.dir, "dream-memory");
    await mkdir(dir);
    const added = await invoke(ctx, ["memory", "agent", "--add", "sanity dream note", "--environment", "demo", "--memory", dir]);
    assert.equal(added.code, 0, added.stderr);
    const dreamed = await invoke(ctx, ["memory", "dream", "--env", "demo", "--no-llm", "--json", "--memory", dir]);
    assert.equal(dreamed.code, 0, dreamed.stderr);
    const result = JSON.parse(dreamed.stdout);
    assert.deepEqual([result.ok, result.skipped, result.environment, result.model.used, result.digest.written], [true, false, "demo", false, true]);
    assert.equal(dreamed.calls, "");
    assert.doesNotMatch(`${dreamed.stdout}\n${dreamed.stderr}`, /Cluster read:/);
    const archived = await invoke(ctx, ["memory", "dream", "archive", "--json", "--memory", dir]);
    assert.equal(archived.code, 0, archived.stderr);
    assert.deepEqual(JSON.parse(archived.stdout).moved, { acks: 0, notes: 0, noteEvents: 0, flags: 0, proposals: 0 });
    const review = await invoke(ctx, ["memory", "dream", "review", "--memory", dir]);
    assert.equal(review.code, 0, review.stderr);
    assert.match(review.stdout, /BEGIN UNTRUSTED MEMORY CONTEXT/);
    assert.match(review.stdout, /The dream inbox has nothing to review\./);
    for (const action of ["apply", "dismiss"]) {
      const missing = await invoke(ctx, ["memory", "dream", action, "drm_000000000000", "--memory", dir]);
      assert.equal(missing.code, 1);
      assert.match(missing.stderr, /No dream item "drm_000000000000"\./);
      assert.equal(missing.calls, "");
    }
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
    const child = spawn(process.execPath, withPlaces(ctx, [
      "src/cli.mjs", "dashboard", "--port", "0", "--config", EXAMPLE,
    ]), { cwd: root, env: envFor(ctx), stdio: ["ignore", "pipe", "pipe"] });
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
  ["sandbox check", async (ctx) => {
    const result = await invoke(ctx, ["sandbox", "check", "--network", "none", "--json"]);
    assert.ok(result.code === 0 || result.code === 1, result.stderr);
    const body = `${result.stdout}\n${result.stderr}`;
    assert.match(body, /backend|seatbelt|bwrap|docker|podman|refus/i);
    assert.equal(result.calls, "");
  }],
  ["sandbox run", async (ctx) => {
    const result = await invoke(ctx, [
      "sandbox", "run", "--dry-run", "--offline", "--network", "none",
      "--", "node", "src/cli.mjs", "memory", "--limit", "1",
    ]);
    assert.ok(result.code === 0 || result.code === 1, `${result.stdout}\n${result.stderr}`);
    assert.match(`${result.stdout}\n${result.stderr}`, /dry-run|refus/i);
    assert.equal(result.calls, "");
  }],
  ["sandbox build", async (ctx) => {
    const result = await invoke(ctx, ["sandbox", "build", "--dry-run"]);
    assert.ok(result.code === 0 || result.code === 1, result.stderr);
    assert.match(`${result.stdout}\n${result.stderr}`, /docker|podman|refus/i);
    assert.equal(result.calls, "");
  }],
]);

test("help walks every command offline", { timeout: 180000 }, async () => {
  assert.deepEqual([...walkers.keys()], LOCKED);
  const ctx = await makeContext();
  const bare = await invoke(ctx, [], { places: false });
  const named = await invoke(ctx, ["help"], { places: false });
  assert.equal(bare.code, 0, bare.stderr);
  assert.equal(named.code, 0, named.stderr);
  const parsed = commandsFromHelp(bare.stdout);
  assert.deepEqual(commandsFromHelp(named.stdout), parsed);
  assert.deepEqual(parsed, LOCKED);
  for (const command of LOCKED) await walkers.get(command)(ctx);
});
