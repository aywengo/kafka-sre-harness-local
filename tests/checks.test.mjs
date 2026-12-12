import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { chmod, mkdir, mkdtemp, readdir, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { collectCluster } from "../src/k8s.mjs";
import { triage } from "../src/triage.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const NOW = new Date("2026-11-24T12:00:00.000Z");

const FAILED_CONNECTOR = {
  items: [{
    metadata: { name: "sink", labels: { "strimzi.io/cluster": "east-connect" } },
    status: { conditions: [{ type: "Ready", status: "False", reason: "NotReady" }], connectorStatus: { connector: { state: "FAILED" }, tasks: [{ id: 0, state: "FAILED", trace: "x\nCaused by: boom" }] } },
  }],
};

// A kubectl that answers by what it was asked, and records every ask.
function fakeKubectl(calls) {
  return async (_bin, args) => {
    calls.push(args.join(" "));
    if (args.includes("kafkaconnector")) return { stdout: JSON.stringify(FAILED_CONNECTOR) };
    return { stdout: JSON.stringify({ items: [] }) };
  };
}

const WITH_CONNECT = { name: "stg", kubeContext: "stub-ctx", namespace: "kafka", kafka: "stg", kafkaConnect: [{ name: "east-connect", namespace: "kc" }], schemaRegistryUrl: "https://registry.example.com" };

test("a check reads only its own parts of the cluster", async () => {
  const connectors = [];
  const facts = await collectCluster(WITH_CONNECT, fakeKubectl(connectors), new Set(["connect"]));
  assert.equal(connectors.length, 2, "only the two Connect calls");
  assert.equal(connectors.every((call) => /kafkaconnect/.test(call)), true);
  assert.equal(connectors.length, 2);
  assert.equal(facts.source, "live");
  assert.equal(facts.lines.some((line) => /^KafkaConnector sink \(east-connect\)/.test(line)), true);

  const pods = [];
  await collectCluster(WITH_CONNECT, fakeKubectl(pods), new Set(["pods", "events"]));
  assert.equal(pods.length, 2);
  assert.equal(pods.some((call) => /\bget kafka -o/.test(call)), false, "not the Kafka resource");

  const all = [];
  await collectCluster(WITH_CONNECT, fakeKubectl(all));
  assert.equal(all.length, 5, "no selection reads everything, as before");

  // A Connect check on an environment with none says so, and reads nothing.
  const none = [];
  const empty = await collectCluster({ ...WITH_CONNECT, kafkaConnect: undefined }, fakeKubectl(none), new Set(["connect"]));
  assert.equal(none.length, 0);
  assert.equal(empty.source, "unread");
  assert.match(empty.errors[0], /stg has no Connect cluster configured/);
});

test("a connectors check reports its own finding, says it was partial, and touches no disk or registry", async () => {
  const calls = [];
  let touched = false;
  const report = await triage(
    { source: "schedule", cluster: "stg", text: "Scheduled connectors check.", playbook: "strimzi-health", check: "connectors" },
    {
      config: { environments: [WITH_CONNECT] }, noLlm: true, now: NOW,
      execImpl: fakeKubectl(calls),
      fetchImpl: async () => { touched = true; throw new Error("registry must not be called"); },
      diskFetchImpl: async () => { touched = true; throw new Error("disk must not be called"); },
      diskToken: async () => { touched = true; throw new Error("no token for a connectors check"); },
    },
  );
  assert.equal(touched, false);
  assert.equal(report.check, "connectors");
  assert.equal(report.clusterRead, "live");
  assert.equal(calls.length, 2);
  assert.equal(report.findings.length, 1);
  assert.match(report.markdown, /^Playbook: strimzi-health\nCheck: connectors\nCluster read: live$/m);
  assert.match(report.markdown, /This was a connectors check, so the rest of stg was not read\./);

  // A full health check says nothing of the kind, and reads everything.
  const full = await triage(
    { source: "schedule", cluster: "stg", text: "x", playbook: "strimzi-health", check: "health" },
    { config: { environments: [WITH_CONNECT] }, noLlm: true, now: NOW, execImpl: fakeKubectl([]), fetchImpl: async () => ({ ok: true, json: async () => [] }) },
  );
  assert.equal(full.markdown.includes("Check:"), false);
  assert.equal(full.markdown.includes("so the rest of"), false);
  assert.match(full.observed.join("\n"), /Schema Registry/, "health still probes the registry");

  await assert.rejects(() => triage({ cluster: "stg", text: "x", check: "lag" }, { config: { environments: [WITH_CONNECT] }, noLlm: true, execImpl: fakeKubectl([]) }), /Unknown check "lag"/);
});

test("a registry check does not call kubectl, and a check that read nothing is unread", async () => {
  let kubectl = 0;
  const execImpl = async () => { kubectl += 1; return { stdout: "{}" }; };
  const read = await triage(
    { cluster: "stg", text: "x", playbook: "strimzi-health", check: "registry" },
    { config: { environments: [WITH_CONNECT] }, noLlm: true, now: NOW, execImpl, fetchImpl: async () => ({ ok: true, json: async () => ["a", "b"] }) },
  );
  assert.equal(kubectl, 0);
  assert.equal(read.clusterRead, "live");
  assert.match(read.observed[0], /Schema Registry https:\/\/registry\.example\.com is reachable, 2 subjects/);

  const noUrl = await triage(
    { cluster: "stg", text: "x", playbook: "strimzi-health", check: "registry" },
    { config: { environments: [{ ...WITH_CONNECT, schemaRegistryUrl: undefined }] }, noLlm: true, now: NOW, execImpl },
  );
  assert.equal(noUrl.clusterRead, "live", "the registry line says it is not set; that is what it read");
});

// ---- a whole tick, with a kubectl stand-in on PATH

async function stubKubectl(dir) {
  const bin = path.join(dir, "bin");
  await mkdir(bin, { recursive: true });
  await writeFile(path.join(dir, "connectors.json"), JSON.stringify(FAILED_CONNECTOR), "utf8");
  await writeFile(path.join(bin, "kubectl"), `#!/bin/sh
case "$*" in
  *"get kafkaconnector"*) cat "${path.join(dir, "connectors.json")}" ;;
  *) echo '{"items":[]}' ;;
esac
`, "utf8");
  await chmod(path.join(bin, "kubectl"), 0o755);
  return bin;
}

function tick(args, env) {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, ["src/cli.mjs", "tick", ...args], { cwd: root, env });
    let stderr = "";
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.stdout.resume();
    child.on("close", (code) => resolve({ code, stderr }));
  });
}

test("a tick runs a loop, sets off the one that follows, alerts once, and records who did what", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-loops-e2e-"));
  const bin = await stubKubectl(dir);
  await writeFile(path.join(dir, "clusters.json"), JSON.stringify({ environments: [{ ...WITH_CONNECT, schemaRegistryUrl: "" }] }), "utf8");
  await writeFile(path.join(dir, "schedules.json"), JSON.stringify({ schedules: [
    { id: "stg-health", cluster: "stg", every: "15m", deliver: ["local"], alert: { when: "new-findings", deliver: ["slack"] } },
    { id: "stg-connectors", cluster: "stg", after: "stg-health", check: "connectors", match: "^KafkaConnector", deliver: ["local"] },
  ] }), "utf8");
  // The tick's audit records go beside the outbox, so the outbox holds only what the test counts.
  const env = { PATH: `${bin}:${process.env.PATH}`, HOME: process.env.HOME, KAFKA_SRE_AUDIT: path.join(dir, "audit") };
  const memory = path.join(dir, "memory");
  const args = (now) => ["--no-llm", "--now", now, "--config", path.join(dir, "clusters.json"), "--schedules", path.join(dir, "schedules.json"), "--state", path.join(dir, "state.json"), "--outbox", path.join(dir, "outbox"), "--memory", memory, "--lock", path.join(dir, "loop.lock")];

  const first = await tick(args(NOW.toISOString()), env);
  assert.equal(first.code, 0, first.stderr);
  assert.match(first.stderr, /alert stg-health: slack skipped \(slack webhook URL is unset\.\)/, "an alert that cannot be sent says so");
  assert.match(first.stderr, /stg-connectors: set off by stg-health/);
  assert.match(first.stderr, /Ran 2 of 2 due schedule\(s\)\./);

  const names = (await readdir(path.join(dir, "outbox"))).sort();
  const files = names.filter((name) => name !== "failures");
  assert.equal(files.length, 3, `the health report, the alert, and the connectors report (${names.join(", ")})`);
  const packetDir = path.join(dir, "outbox", "failures");
  const packets = names.includes("failures") ? (await readdir(packetDir)).filter((name) => name.endsWith(".md")) : [];
  assert.ok(packets.length > 0, "a named Kafka with 0 items writes a scrubbed failure packet");
  const texts = await Promise.all(files.map((name) => readFile(path.join(dir, "outbox", name), "utf8")));
  const alert = texts.find((text) => text.startsWith("# ALERT stg: 1 new finding (loop stg-health)"));
  assert.ok(alert, "the alert says what is new and in which loop");
  const connectors = texts.find((text) => /^Check: connectors$/m.test(text));
  assert.match(connectors, /Set off by stg-health \(new-findings\): KafkaConnector sink \(east-connect\)/);
  assert.match(connectors, /This was a connectors check/);

  const log = (await readFile(path.join(memory, "actions", "2026-11", "log.jsonl"), "utf8")).trim().split("\n").map((line) => JSON.parse(line));
  assert.deepEqual(log.map((row) => `${row.kind}:${row.schedule}:${row.check}`).sort(), ["alert:stg-health:health", "tick:stg-connectors:connectors", "tick:stg-health:health"]);

  // Twenty minutes later the same connector is still failing: not new, so no alert and no trigger.
  const second = await tick(args(new Date(NOW.getTime() + 20 * 60_000).toISOString()), env);
  assert.equal(second.code, 0, second.stderr);
  assert.match(second.stderr, /Ran 1 of 1 due schedule\(s\)\./);
  assert.equal(second.stderr.includes("alert stg-health"), false);
  assert.equal(second.stderr.includes("set off by"), false);
  const later = (await readdir(path.join(dir, "outbox"))).filter((name) => name !== "failures");
  assert.equal(later.length, 4, "only the new health report");
});
