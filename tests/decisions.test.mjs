import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { loadJson } from "../src/clusters.mjs";
import { renderPreview, runProposal } from "../src/gitops.mjs";
import {
  appendDecision,
  buildMemoryBrief,
  digestSourceHash,
  matchActiveDecisions,
  memoryPaths,
  readDecisions,
  readJournal,
  supersedeDecision,
  writeDigest,
} from "../src/memory.mjs";
import { triage } from "../src/triage.mjs";
import { argvOf, runCli, workspace } from "./gitops-fixture.mjs";
import { startFixture } from "./verifier-fixture.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const NOW = new Date("2026-11-20T10:00:00.000Z");
const LATER = new Date("2027-01-01T00:00:00.000Z");

function run(args) {
  return spawnSync(process.execPath, ["src/cli.mjs", ...args], { cwd: root, encoding: "utf8" });
}

async function directory() {
  return mkdtemp(path.join(tmpdir(), "kafka-sre-decisions-"));
}

function decision(extra = {}) {
  return {
    topic: "infra",
    title: "Keep the fence",
    decision: "Leave the setting as it is.",
    because: "It was chosen on purpose.",
    environment: "prod",
    ...extra,
  };
}

test("the example decision file reads as active legacy-1 and is not rewritten", async () => {
  const file = path.join(root, "examples", "memory", "decisions.jsonl");
  const before = await readFile(file);
  const rows = await readDecisions(path.join(root, "examples", "memory"), { status: "all", now: NOW });
  const active = await readDecisions(path.join(root, "examples", "memory"), { now: NOW });
  const after = await readFile(file);
  assert.deepEqual(after, before);
  assert.equal(JSON.parse(before.toString()).id, undefined);
  assert.equal(rows.length, 1);
  assert.equal(rows[0].id, "legacy-1");
  assert.equal(rows[0].status, "active");
  assert.equal(active[0].id, "legacy-1");
  assert.equal(before.toString().includes("legacy-1"), false);
});

test("a v0.1.0 row with no new fields still parses, and legacy ids do not take a DEC number", async () => {
  const dir = await directory();
  const file = memoryPaths(dir).decisions;
  const legacy = { at: "2026-11-20T17:05:00.000Z", topic: "infra", title: "Old fence", decision: "Stay", because: "Because", environment: "prod" };
  const lines = [
    legacy,
    { ...legacy, id: "DEC-2026-007", title: "Seven" },
    { ...legacy, id: "note-1", title: "Ignored" },
    { ...legacy, title: "Fourth" },
  ];
  await writeFile(file, `${lines.map((row) => JSON.stringify(row)).join("\n")}\n`);
  const before = await readFile(file);
  const rows = await readDecisions(dir, { status: "all", now: NOW });
  assert.deepEqual(rows.map((row) => row.id), ["legacy-1", "DEC-2026-007", "note-1", "legacy-4"]);
  assert.equal(rows[0].status, "active");
  assert.equal(rows[0].title, "Old fence");
  assert.deepEqual(await readFile(file), before, "reading does not write the legacy id back");

  const next = await appendDecision(dir, decision({ title: "Next" }), NOW);
  assert.equal(next.id, "DEC-2026-008");
  assert.equal(next.at.slice(0, 4), "2026");
  const year = await appendDecision(dir, decision({ title: "Next year" }), LATER);
  assert.equal(year.id, "DEC-2027-001");
  assert.equal(year.at.startsWith("2027-"), true);

  const wide = await directory();
  await writeFile(memoryPaths(wide).decisions, `${JSON.stringify({ ...legacy, id: "DEC-2026-999" })}\n`);
  const grown = await appendDecision(wide, decision({ title: "Past 999" }), NOW);
  assert.equal(grown.id, "DEC-2026-1000");
});

test("topics, secrets, links, and a temporary row without a revisit day", async () => {
  const dir = await directory();
  const ops = await appendDecision(dir, decision({ topic: "ops", title: "Ops alias" }), NOW);
  assert.equal(ops.topic, "operations");
  const infra = await appendDecision(dir, decision({ topic: "infrastructure", title: "Infra alias" }), NOW);
  assert.equal(infra.topic, "infra");
  await assert.rejects(
    () => appendDecision(dir, decision({ topic: "yolo" })),
    /architecture, infra, operations, incident, slo-exception, security/,
  );

  const secret = "xoxb-test-token";
  const stored = await appendDecision(dir, decision({
    title: `token ${secret}`,
    decision: "Keep it.",
    because: "password=hunter2secret",
    rollback_trigger: `bearer ${secret}abcdef`,
  }), NOW);
  const text = await readFile(memoryPaths(dir).decisions, "utf8");
  assert.equal(text.includes(secret), false);
  assert.equal(text.includes("hunter2secret"), false);
  assert.match(stored.title, /\[redacted\]/);

  const file = memoryPaths(dir).decisions;
  const before = await readFile(file);
  await assert.rejects(
    () => appendDecision(dir, decision({ status: "temporary", title: "No day" })),
    /revisit-by/,
  );
  assert.deepEqual(await readFile(file), before, "a rejected temporary decision writes nothing");
  await assert.rejects(
    () => appendDecision(dir, decision({ links: Array.from({ length: 9 }, (_, index) => `L${index}`) })),
    /at most 8 links/,
  );
  assert.deepEqual(await readFile(file), before);

  const temporary = await appendDecision(dir, decision({
    status: "temporary",
    title: "Short exception",
    revisit_by: "2026-12-01",
    alternatives_rejected: ["Drop the topic"],
    links: ["INC-1"],
    cluster: "demo",
    namespace: "kafka",
    resource: "KafkaTopic/events",
  }), NOW);
  assert.equal(temporary.status, "temporary");
  assert.equal(temporary.revisit_by, "2026-12-01");
  assert.deepEqual(temporary.scope, { cluster: "demo", namespace: "kafka", resource: "KafkaTopic/events" });
  assert.equal(temporary.scope.cluster, "demo");
});

test("supersede hides the old id from active and keeps it in the full history", async () => {
  const dir = await directory();
  const first = await appendDecision(dir, decision({ title: "OLD_FENCE" }), NOW);
  const file = memoryPaths(dir).decisions;
  const original = await readFile(file);
  await assert.rejects(() => supersedeDecision(dir, "DEC-2026-999", { decision: "Other.", because: "Because." }, NOW), /No decision has id/);
  assert.deepEqual(await readFile(file), original);

  const second = await supersedeDecision(dir, first.id, { decision: "The new rule.", because: "The old one ended." }, NOW);
  assert.equal(second.supersedes, first.id);
  assert.equal(second.status, "active");
  assert.notEqual(second.id, first.id);
  const after = await readFile(file);
  assert.equal(after.subarray(0, original.length).equals(original), true, "the old line is not rewritten");

  const active = await readDecisions(dir, { status: "active", now: NOW });
  const all = await readDecisions(dir, { status: "all", now: NOW });
  assert.equal(active.some((row) => row.id === first.id), false);
  assert.equal(active.some((row) => row.id === second.id), true);
  assert.equal(all.find((row) => row.id === first.id).status, "superseded");
  assert.equal(all.find((row) => row.id === second.id).status, "active");
});

test("a temporary row before warsawDay is overdue, and another resource or environment does not match", async () => {
  const dir = await directory();
  await appendDecision(dir, decision({
    status: "temporary", title: "OVERDUE_FENCE", revisit_by: "2026-11-19", environment: "prod",
  }), NOW);
  await appendDecision(dir, decision({
    status: "temporary", title: "DUE_TODAY", revisit_by: "2026-11-20", environment: "prod",
  }), NOW);
  const overdue = await readDecisions(dir, { status: "overdue", now: NOW });
  assert.deepEqual(overdue.map((row) => row.title), ["OVERDUE_FENCE"]);
  assert.equal(overdue[0].overdue, true);
  const active = await readDecisions(dir, { now: NOW });
  assert.equal(active.some((row) => row.title === "DUE_TODAY" && row.overdue), false);

  await appendDecision(dir, decision({ title: "DEV_FENCE", environment: "dev" }), NOW);
  await appendDecision(dir, decision({ title: "STG_FENCE", environment: "stg" }), NOW);
  await appendDecision(dir, decision({ title: "GLOBAL_FENCE", environment: "" }), NOW);
  await appendDecision(dir, decision({ title: "THIS_RESOURCE", environment: "prod", cluster: "demo", resource: "KafkaTopic/events" }), NOW);
  await appendDecision(dir, decision({ title: "OTHER_RESOURCE", environment: "prod", resource: "KafkaTopic/other" }), NOW);
  const prod = await readDecisions(dir, { env: "prod", status: "all", now: NOW });
  const titles = prod.map((row) => row.title);
  assert.equal(titles.includes("DEV_FENCE"), false);
  assert.equal(titles.includes("STG_FENCE"), false);
  assert.equal(titles.includes("GLOBAL_FENCE"), true);
  assert.equal(titles.includes("OVERDUE_FENCE"), true);

  const matched = await matchActiveDecisions(dir, {
    environment: "prod", cluster: "demo", namespace: "kafka", resource: "KafkaTopic/events", now: NOW,
  });
  const matchedTitles = matched.map((row) => row.title);
  assert.equal(matchedTitles.includes("OTHER_RESOURCE"), false);
  assert.equal(matchedTitles.includes("THIS_RESOURCE"), true);
  assert.equal(matchedTitles.includes("GLOBAL_FENCE"), true);
  assert.equal(matchedTitles.includes("DEV_FENCE"), false);
  const otherCluster = await matchActiveDecisions(dir, {
    environment: "prod", cluster: "other", namespace: "kafka", resource: "KafkaTopic/events", now: NOW,
  });
  assert.equal(otherCluster.some((row) => row.title === "THIS_RESOURCE"), false);
});

test("parallel writers take distinct ids and the memory brief drops a superseded row", async () => {
  const dir = await directory();
  const written = await Promise.all([0, 1, 2].map((index) => appendDecision(dir, decision({ title: `P${index}`, decision: `D${index}` }), NOW)));
  assert.deepEqual(written.map((row) => row.id).sort(), ["DEC-2026-001", "DEC-2026-002", "DEC-2026-003"]);

  const old = await appendDecision(dir, decision({ title: "SUPERSEDED_MARKER", decision: "OLD_DECISION_TEXT" }), NOW);
  await supersedeDecision(dir, old.id, { title: "REPLACEMENT_TITLE", decision: "REPLACEMENT_MARKER", because: "Replaced." }, NOW);
  await appendDecision(dir, decision({
    status: "temporary", title: "TEMP_OVERDUE", decision: "HOLD_TEMP_TEXT", revisit_by: "2026-11-01",
  }), NOW);
  const text = await buildMemoryBrief(dir, { env: "prod", now: NOW });
  assert.equal(text.includes("SUPERSEDED_MARKER"), false);
  assert.equal(text.includes("OLD_DECISION_TEXT"), false);
  assert.match(text, /REPLACEMENT_MARKER/);
  assert.match(text, /TEMP_OVERDUE/);
  assert.match(text, /overdue/);

  const freshDir = await directory();
  const row = {
    at: NOW.toISOString(), topic: "infra", title: "Fence", decision: "KEEP_MARKER", because: "because", environment: "prod", links: ["ticket-1"],
  };
  await writeFile(memoryPaths(freshDir).decisions, `${JSON.stringify(row)}\n`);
  const hash = digestSourceHash({ decisions: await readJournal(memoryPaths(freshDir).decisions), notes: [] });
  assert.equal(hash, digestSourceHash({ decisions: [{ ...row, id: "DEC-2026-004", status: "active" }], notes: [] }));
  await writeDigest(freshDir, "prod", { text: "FRESH_OPTIONAL_MARKER", sourceHash: hash, now: NOW });
  const fresh = await buildMemoryBrief(freshDir, { env: "prod", now: NOW });
  assert.match(fresh, /FRESH_OPTIONAL_MARKER/);
  assert.match(fresh, /KEEP_MARKER/);
});

test("triage and propose print active decisions only when one matches", async () => {
  const [config, incident] = await Promise.all([
    loadJson(new URL("../config/clusters.example.json", import.meta.url)),
    loadJson(new URL("../incidents/example-lag.json", import.meta.url)),
  ]);
  const options = {
    config,
    noLlm: true,
    now: NOW,
    fetchImpl: async () => { throw new Error("network"); },
    execImpl: async () => { throw new Error("kubectl"); },
  };
  const plain = await triage(incident, options);
  const emptyDir = await directory();
  const quiet = await triage(incident, { ...options, memoryDir: emptyDir });
  assert.equal(quiet.markdown, plain.markdown);
  assert.equal(plain.markdown.includes("Active operational decisions"), false);

  const miss = await directory();
  await appendDecision(miss, decision({ title: "OTHER_ENV", environment: "dev" }), NOW);
  await appendDecision(miss, decision({ title: "OTHER_RESOURCE", environment: "demo", resource: "KafkaTopic/other" }), NOW);
  const missed = await triage(incident, { ...options, memoryDir: miss });
  assert.equal(missed.markdown, plain.markdown);

  const hit = await directory();
  await appendDecision(hit, decision({
    title: "MATCHED_DECISION", decision: "Do not raise retention.", because: "Disk is still tight.", environment: "demo",
  }), NOW);
  const matched = await triage({ ...incident, resource: "orders" }, { ...options, memoryDir: hit });
  assert.match(matched.markdown, /## Active operational decisions/);
  assert.match(matched.markdown, /MATCHED_DECISION/);
  const scoped = await directory();
  await appendDecision(scoped, decision({ title: "SCOPED_OUT", environment: "demo", resource: "orders-other" }), NOW);
  await appendDecision(scoped, decision({ title: "SCOPED_IN", environment: "demo", resource: "orders" }), NOW);
  const scopedReport = await triage({ ...incident, resource: "orders" }, { ...options, memoryDir: scoped });
  assert.match(scopedReport.markdown, /SCOPED_IN/);
  assert.equal(scopedReport.markdown.includes("SCOPED_OUT"), false);

  const view = {
    decision: {
      id: "prop",
      environment: { name: "demo", matched: true, gitopsManaged: true, gitopsController: "argocd" },
      targets: [],
      verification: null,
      judge: { enabled: false },
      patch: null,
    },
    word: "deny",
    reason: "The environment is read-only.",
  };
  const preview = renderPreview(view);
  assert.equal(renderPreview({ ...view, activeDecisions: [] }), preview);
  assert.equal(preview.includes("Active operational decisions"), false);
  const shown = renderPreview({
    ...view,
    activeDecisions: [{ id: "DEC-2026-001", status: "active", environment: "demo", title: "Keep it", decision: "Leave it.", because: "On purpose." }],
  });
  assert.match(shown, /## Active operational decisions/);
  assert.ok(shown.indexOf("Active operational decisions") < shown.indexOf("Patch:"));

  const fixture = await startFixture({ kind: "pass" });
  try {
    const verifier = { baseUrl: fixture.url, timeoutMs: 2000 };
    const w = await workspace("decisions-propose", { verifiedAt: "2026-11-19" });
    const none = await runProposal(w.args(), { now: NOW, verifier });
    const empty = await runProposal(w.args(), { now: NOW, verifier, memoryDir: await directory() });
    assert.equal(empty.stdout, none.stdout);
    assert.equal(none.stdout.includes("Active operational decisions"), false);

    const other = await directory();
    await appendDecision(other, decision({ title: "PROPOSE_OTHER", environment: "demo", resource: "KafkaTopic/other" }), NOW);
    const skipped = await runProposal(w.args(), { now: NOW, verifier, memoryDir: other });
    assert.equal(skipped.stdout, none.stdout);

    const memory = await directory();
    await appendDecision(memory, decision({
      title: "PROPOSE_MATCH", decision: "Do not shrink events.", because: "Consumers still replay it.",
      environment: "demo", namespace: "kafka", resource: "KafkaTopic/events",
    }), NOW);
    await appendDecision(memory, decision({ title: "PROPOSE_DEV", environment: "dev" }), NOW);
    const proposed = await runProposal(w.args(), { now: NOW, verifier, memoryDir: memory });
    assert.match(proposed.stdout, /## Active operational decisions/);
    assert.match(proposed.stdout, /PROPOSE_MATCH/);
    assert.equal(proposed.stdout.includes("PROPOSE_DEV"), false);
    assert.equal(proposed.stdout.includes("PROPOSE_OTHER"), false);
    assert.ok(proposed.stdout.indexOf("Active operational decisions") < proposed.stdout.indexOf("Diff:"));
  } finally {
    await fixture.close();
  }
});

test("the CLI lists decisions, rejects a temporary row with nothing written, and supersedes by appending", async () => {
  const dir = await directory();
  const refused = run([
    "memory", "decision", "--memory", dir, "--topic", "ops", "--title", "Hold",
    "--decision", "Hold the exception.", "--because", "Disk.", "--status", "temporary",
  ]);
  assert.notEqual(refused.status, 0);
  assert.equal(refused.stdout, "");
  assert.match(refused.stderr, /revisit-by/);
  await assert.rejects(() => readFile(memoryPaths(dir).decisions, "utf8"));

  const created = run([
    "memory", "decision", "--memory", dir, "--now", NOW.toISOString(), "--topic", "operations",
    "--title", "Hold", "--decision", "Hold the exception.", "--because", "Disk.",
    "--environment", "prod", "--status", "temporary", "--revisit-by", "2026-11-01",
    "--alternative", "Delete the topic", "--alternative", "Add a broker", "--link", "INC-1",
  ]);
  assert.equal(created.status, 0, created.stderr);
  assert.match(created.stdout, /^DEC-2026-001 /);
  const replaced = run([
    "memory", "supersede", "DEC-2026-001", "--memory", dir, "--now", NOW.toISOString(),
    "--decision", "The exception ended.", "--because", "Disk recovered.",
  ]);
  assert.equal(replaced.status, 0, replaced.stderr);
  assert.match(replaced.stdout, /^DEC-2026-002 supersedes DEC-2026-001/);

  const active = run(["memory", "decisions", "--memory", dir, "--env", "prod", "--json", "--now", NOW.toISOString()]);
  assert.equal(active.status, 0, active.stderr);
  const activeRows = JSON.parse(active.stdout);
  assert.deepEqual(activeRows.map((row) => row.id), ["DEC-2026-002"]);
  const all = JSON.parse(run(["memory", "decisions", "--memory", dir, "--status", "all", "--json", "--now", NOW.toISOString()]).stdout);
  assert.equal(all.find((row) => row.id === "DEC-2026-001").status, "superseded");
  assert.equal(all.find((row) => row.id === "DEC-2026-002").status, "active");

  const outbox = await directory();
  const incident = path.join(root, "incidents", "example-lag.json");
  const without = run([
    "triage", "--file", incident, "--config", "config/clusters.example.json", "--no-llm",
    "--outbox", outbox, "--memory", dir, "--lock", path.join(dir, "loop.lock"), "--now", NOW.toISOString(),
  ]);
  assert.equal(without.status, 0, without.stderr);
  assert.equal(without.stdout.includes("Active operational decisions"), false);
  const shown = await directory();
  await appendDecision(shown, decision({
    title: "CLI_MATCH", decision: "Do not restart demo.", because: "The decision still holds.", environment: "demo",
  }), NOW);
  const withMatch = run([
    "triage", "--file", incident, "--config", "config/clusters.example.json", "--no-llm",
    "--outbox", path.join(outbox, "next"), "--memory", shown, "--lock", path.join(shown, "loop.lock"), "--now", NOW.toISOString(),
  ]);
  assert.equal(withMatch.status, 0, withMatch.stderr);
  assert.match(withMatch.stdout, /## Active operational decisions/);
  assert.match(withMatch.stdout, /CLI_MATCH/);
});

test("propose through the CLI prints a matching decision and leaves a non-matching run unchanged", async () => {
  const fixture = await startFixture({ kind: "pass" });
  try {
    const w = await workspace("decisions-cli");
    const env = { KAFKA_SRE_VERIFIER_URL: fixture.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "5000" };
    const empty = await directory();
    const quiet = await runCli(["propose", ...argvOf(w.flags()), "--memory", empty], { env });
    assert.equal(quiet.code, 0, quiet.stderr);
    assert.equal(quiet.stdout.includes("Active operational decisions"), false);
    const other = await directory();
    await appendDecision(other, decision({ title: "CLI_OTHER", environment: "demo", resource: "KafkaTopic/other" }), NOW);
    const skipped = await runCli(["propose", ...argvOf(w.flags()), "--memory", other], { env });
    assert.equal(skipped.stdout, quiet.stdout);
    const memory = await directory();
    await appendDecision(memory, decision({
      title: "CLI_PROPOSE", decision: "Leave events alone.", because: "Retention was set on purpose.",
      environment: "demo", namespace: "kafka", resource: "KafkaTopic/events",
    }), NOW);
    const matched = await runCli(["propose", ...argvOf(w.flags()), "--memory", memory], { env });
    assert.equal(matched.code, 0, matched.stderr);
    assert.match(matched.stdout, /## Active operational decisions/);
    assert.match(matched.stdout, /CLI_PROPOSE/);
    const asJson = await runCli(["propose", ...argvOf(w.flags({ json: true })), "--memory", memory], { env });
    assert.equal(asJson.code, 0, asJson.stderr);
    assert.equal(asJson.stdout.includes("Active operational decisions"), false);
    assert.equal(JSON.parse(asJson.stdout).action, "allow");
  } finally {
    await fixture.close();
  }
});
