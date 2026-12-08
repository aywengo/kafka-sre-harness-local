import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdir, mkdtemp, readFile, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { appendAudit, hashRequest, INCIDENT_ID } from "../src/audit.mjs";
import { addAgentNote, appendAck, appendAction, appendDecision } from "../src/memory.mjs";
import { buildTimeline, parseSince, renderTimeline, timelineJson } from "../src/timeline.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const INCIDENT = "inc_demo.042";
const at = (iso) => new Date(iso);

function reqOf(text) {
  return hashRequest(text).slice("sha256:".length, "sha256:".length + 12);
}

async function fixture() {
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-timeline-"));
  const auditDir = path.join(memory, "audit");
  const outbox = path.join(memory, "outbox");
  await appendAction(memory, {
    kind: "triage", environment: "stg", summary: "triage stg", ok: true,
    correlation_id: "cor_aaaaaaaa", incident_id: INCIDENT,
  }, at("2026-12-08T08:00:00.000Z"));
  await appendAudit(auditDir, {
    event: "report", source: "cli", tool: "triage", requestKind: "incident",
    requestHash: hashRequest("triage-stg"), environment: "stg",
    correlationId: "cor_aaaaaaaa", incidentId: INCIDENT,
    gate: { action: "allow" }, finalVerdict: "allow", operator: "not-asked",
  }, at("2026-12-08T08:00:05.000Z"));
  await appendAction(memory, {
    kind: "triage", environment: "prod", summary: "prod copy", ok: true, incident_id: INCIDENT,
  }, at("2026-12-08T08:10:00.000Z"));
  await appendAction(memory, {
    kind: "health", environment: "stg", summary: "other incident", ok: true, incident_id: "inc_other.99",
  }, at("2026-12-08T08:15:00.000Z"));
  await appendAction(memory, {
    kind: "tick", environment: "stg", summary: "legacy check", ok: true,
  }, at("2026-12-08T08:30:00.000Z"));
  await appendAudit(auditDir, {
    event: "gate", source: "cli", tool: "gate", requestKind: "command",
    requestHash: hashRequest("old-gate"), environment: "stg",
    gate: { action: "allow" }, finalVerdict: "allow", operator: "not-asked",
  }, at("2026-12-08T07:00:00.000Z"));
  await appendAudit(auditDir, {
    event: "gate", source: "cli", tool: "gate", requestKind: "command",
    requestHash: hashRequest("blocked-call"), environment: "stg",
    correlationId: "cor_bbbbbbbb", incidentId: INCIDENT,
    gate: { action: "block" }, finalVerdict: "block", operator: "rejected",
  }, at("2026-12-08T09:00:00.000Z"));
  await appendDecision(memory, {
    topic: "incident", title: "Hold the connector", decision: "Leave orders-sink paused.",
    because: "The owner asked.", environment: "stg", links: [INCIDENT],
  }, at("2026-12-08T10:00:00.000Z"));
  await appendAck(memory, {
    environment: "stg", key: "connector|paused", label: "orders-sink paused", reason: "known until Friday",
  }, at("2026-12-08T10:30:00.000Z"));
  await addAgentNote(memory, "Shift note for stg.", at("2026-12-08T10:45:00.000Z"), { environment: "stg" });
  await appendAction(memory, {
    kind: "propose", environment: "stg", summary: "propose redirect", ok: true,
    correlation_id: "cor_cccccccc", incident_id: INCIDENT,
  }, at("2026-12-08T11:00:00.000Z"));
  await appendAudit(auditDir, {
    event: "proposal", source: "cli", tool: "propose", requestKind: "proposal",
    requestHash: hashRequest("propose-stg"), environment: "stg",
    correlationId: "cor_cccccccc", incidentId: INCIDENT,
    gate: { action: "redirect" }, finalVerdict: "redirect", operator: "approved",
  }, at("2026-12-08T11:00:05.000Z"));
  await appendAction(memory, {
    kind: "health", environment: "stg", summary: "follow-up read", ok: true, outcome: "cleared", incident_id: INCIDENT,
  }, at("2026-12-08T12:00:00.000Z"));
  return { memory, auditDir, outbox };
}

function line(text, label) {
  return text.split("\n").find((entry) => entry.includes(`| ${label} |`));
}

test("a fixture timeline is triage, an audit-only block, a decision, propose, then cleared", async () => {
  assert.equal(INCIDENT_ID.test(INCIDENT), true);
  const { memory, auditDir } = await fixture();
  const result = await buildTimeline({ memoryPath: memory, auditDir, incident: INCIDENT, env: "stg" });
  assert.deepEqual(result.entries.map((entry) => entry.label), ["triage", "block", "decision", "propose", "cleared"]);
  assert.equal(result.entries.some((entry) => entry.summary.includes("legacy check")), false);
  assert.equal(result.entries.some((entry) => entry.summary.includes("prod copy")), false);
  assert.equal(result.entries.some((entry) => entry.summary.includes("other incident")), false);
  assert.equal(result.entries.some((entry) => entry.source === "ack" || entry.source === "note"), false);

  const text = renderTimeline(result);
  let from = -1;
  for (const label of ["triage", "block", "decision", "propose", "cleared"]) {
    const atIndex = text.indexOf(`| ${label} |`, from + 1);
    assert.ok(atIndex > from, label);
    from = atIndex;
  }
  assert.match(text, /Historical harness records, not live cluster state\. Times are Europe\/Warsaw and UTC\./);
  assert.match(text, /3 actions, 1 audit row, 1 decision, 0 acknowledgements, 0 notes\./);
  assert.match(line(text, "triage"), new RegExp(`\\[gate=allow verdict=allow operator=not-asked req=${reqOf("triage-stg")}\\]`));
  assert.match(line(text, "block"), new RegExp(`\\[gate=block verdict=block operator=rejected req=${reqOf("blocked-call")}\\]`));
  assert.match(line(text, "propose"), /\[gate=redirect verdict=redirect operator=approved req=[0-9a-f]{12}\]/);
  assert.match(line(text, "decision"), /Hold the connector/);
  assert.equal(line(text, "cleared").includes("["), false);
  assert.equal(/\bObserved\b/.test(text), false);

  const parsed = JSON.parse(timelineJson(result));
  assert.deepEqual(parsed.entries.map((entry) => entry.label), result.entries.map((entry) => entry.label));
  assert.equal(timelineJson(result).includes("# Journal timeline"), false);
  assert.equal(parsed.historical, true);
});

test("an empty window prints no invented entries, and a v0.1.0 row stays out of an incident join", async () => {
  const { memory, auditDir } = await fixture();
  const empty = await buildTimeline({
    memoryPath: memory,
    auditDir,
    incident: INCIDENT,
    since: at("2020-01-01T00:00:00.000Z"),
    until: at("2020-01-01T01:00:00.000Z"),
  });
  assert.deepEqual(empty.entries, []);
  const text = renderTimeline(empty);
  assert.match(text, /0 actions, 0 audit rows, 0 decisions, 0 acknowledgements, 0 notes\./);
  assert.equal(text.includes("triage"), false);
  assert.equal(text.includes("legacy check"), false);
  assert.equal(text.includes("Hold the connector"), false);
  assert.equal(/\bObserved\b/.test(text), false);

  const window = await buildTimeline({
    memoryPath: memory,
    auditDir,
    env: "stg",
    since: at("2026-12-08T08:00:00.000Z"),
    until: at("2026-12-08T13:00:00.000Z"),
  });
  assert.equal(window.entries.some((entry) => entry.summary.includes("legacy check")), true);
  assert.equal(window.entries.some((entry) => entry.label === "block"), false, "an audit row with no action is only added for an incident");
  assert.equal(window.entries.some((entry) => entry.summary.includes("prod copy")), false);
  assert.equal(window.entries.some((entry) => entry.source === "ack"), true);
  assert.equal(window.entries.some((entry) => entry.summary.includes("Shift note for stg.")), true);

  const incident = await buildTimeline({ memoryPath: memory, auditDir, incident: INCIDENT, env: "stg" });
  assert.equal(incident.entries.some((entry) => entry.summary.includes("legacy check")), false);

  const missing = await mkdtemp(path.join(tmpdir(), "kafka-sre-timeline-empty-"));
  const blank = await buildTimeline({ memoryPath: path.join(missing, "memory"), auditDir: path.join(missing, "audit") , since: at("2026-12-08T00:00:00.000Z") });
  assert.deepEqual(blank.entries, []);
});

test("the timeline command requires an incident or a since, and an invalid id is not written", async () => {
  const { memory, auditDir, outbox } = await fixture();
  const run = (args, audit = auditDir) => spawnSync(process.execPath, ["src/cli.mjs", "journal", "timeline", "--memory", memory, "--outbox", outbox, ...args], {
    cwd: root,
    encoding: "utf8",
    env: { PATH: process.env.PATH, HOME: process.env.HOME, KAFKA_SRE_AUDIT: audit },
  });

  const usage = run([]);
  assert.notEqual(usage.status, 0);
  assert.match(usage.stderr, /journal timeline --incident <inc_id>/);
  assert.equal(usage.stdout, "");

  const raw = "password=hunter2";
  const freshAudit = path.join(memory, "audit-unused");
  const bad = run(["--incident", raw, "--out"], freshAudit);
  assert.notEqual(bad.status, 0);
  assert.match(bad.stderr, /--incident is not a valid incident id\./);
  assert.equal(bad.stdout.includes(raw), false);
  assert.equal(bad.stderr.includes(raw), false);
  await assert.rejects(() => stat(freshAudit), { code: "ENOENT" });
  await assert.rejects(() => stat(path.join(outbox, "timeline")), { code: "ENOENT" });

  const badSince = run(["--since", "12h"]);
  assert.notEqual(badSince.status, 0);
  assert.match(badSince.stderr, /--since is 6h, 24h, 7d, or an ISO timestamp\./);
  assert.equal(badSince.stderr.includes("12h"), false);

  const json = run(["--incident", INCIDENT, "--env", "stg", "--json"]);
  assert.equal(json.status, 0, json.stderr);
  const parsed = JSON.parse(json.stdout);
  assert.deepEqual(parsed.entries.map((entry) => entry.label), ["triage", "block", "decision", "propose", "cleared"]);
  assert.equal(json.stdout.includes("# Journal timeline"), false);
  assert.equal(/\bObserved\b/.test(json.stdout), false);

  const written = run(["--incident", INCIDENT, "--env", "stg", "--out"]);
  assert.equal(written.status, 0, written.stderr);
  const fileLine = written.stdout.trim().split("\n").at(-1);
  assert.equal(path.basename(fileLine), "timeline-inc_demo.042-stg.md");
  const full = path.resolve(root, fileLine);
  assert.equal(full.startsWith(path.join(outbox, "timeline") + path.sep), true);
  const file = await readFile(full, "utf8");
  assert.equal(file, renderTimeline(await buildTimeline({ memoryPath: memory, auditDir, incident: INCIDENT, env: "stg" })));
  assert.equal(file.includes("timeline-inc_demo.042-stg.md"), false);
  assert.match(file, /Europe\/Warsaw/);
  assert.match(file, /UTC/);
});

test("a six hour window keeps the rows inside it and drops the ones before it", async () => {
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-timeline-6h-"));
  const auditDir = path.join(memory, "no-audit");
  await appendAction(memory, { kind: "health", environment: "stg", summary: "inside window", ok: true }, at("2026-12-08T07:00:00.000Z"));
  await appendAction(memory, { kind: "health", environment: "stg", summary: "outside window", ok: true }, at("2026-12-08T05:00:00.000Z"));
  const now = at("2026-12-08T12:00:00.000Z");
  const { since, untilDefault } = parseSince("6h", now);
  const result = await buildTimeline({ memoryPath: memory, auditDir, since, until: untilDefault });
  assert.deepEqual(result.entries.map((entry) => entry.summary), ["inside window"]);
  const run = spawnSync(process.execPath, ["src/cli.mjs", "journal", "timeline", "--since", "6h", "--now", "2026-12-08T12:00:00.000Z", "--memory", memory, "--outbox", path.join(memory, "outbox"), "--json"], {
    cwd: root,
    encoding: "utf8",
    env: { PATH: process.env.PATH, HOME: process.env.HOME, KAFKA_SRE_AUDIT: auditDir },
  });
  assert.equal(run.status, 0, run.stderr);
  assert.deepEqual(JSON.parse(run.stdout).entries.map((entry) => entry.summary), ["inside window"]);
  assert.equal(run.stdout.includes("outside window"), false);
  await assert.rejects(() => stat(auditDir), { code: "ENOENT" });
});

test("a shared correlation id attaches only the audit for that action's environment", async () => {
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-timeline-shared-"));
  const auditDir = path.join(memory, "audit");
  const correlation = "cor_dddddddd";
  const stgReq = reqOf("stg-shared");
  const prodReq = reqOf("prod-shared");
  const unscopedReq = reqOf("unscoped-shared");
  await appendAction(memory, {
    kind: "health", environment: "stg", summary: "stg check", ok: true, correlation_id: correlation,
  }, at("2026-12-08T08:00:00.000Z"));
  await appendAudit(auditDir, {
    event: "gate", source: "cli", tool: "gate", requestKind: "command",
    requestHash: hashRequest("stg-shared"), environment: "stg", correlationId: correlation,
    gate: { action: "allow" }, finalVerdict: "allow", operator: "not-asked",
  }, at("2026-12-08T08:00:01.000Z"));
  await appendAction(memory, {
    kind: "health", environment: "prod", summary: "prod check", ok: true, correlation_id: correlation,
  }, at("2026-12-08T09:00:00.000Z"));
  await appendAudit(auditDir, {
    event: "gate", source: "cli", tool: "gate", requestKind: "command",
    requestHash: hashRequest("prod-shared"), environment: "prod", correlationId: correlation, incidentId: INCIDENT,
    gate: { action: "deny" }, finalVerdict: "deny", operator: "not-asked",
  }, at("2026-12-08T09:00:01.000Z"));
  await appendAction(memory, {
    kind: "health", environment: "stg", summary: "unscoped join", ok: true, correlation_id: "cor_eeeeeeee",
  }, at("2026-12-08T10:00:00.000Z"));
  await appendAudit(auditDir, {
    event: "gate", source: "cli", tool: "gate", requestKind: "command",
    requestHash: hashRequest("unscoped-shared"), correlationId: "cor_eeeeeeee",
    gate: { action: "ask" }, finalVerdict: "ask", operator: "not-asked",
  }, at("2026-12-08T10:00:01.000Z"));

  const since = at("2026-12-08T00:00:00.000Z");
  const until = at("2026-12-08T12:00:00.000Z");
  const stg = await buildTimeline({ memoryPath: memory, auditDir, env: "stg", since, until });
  assert.deepEqual(stg.entries.map((entry) => entry.summary), ["stg check", "unscoped join"]);
  assert.equal(stg.entries[0].join.verdict, "allow");
  assert.equal(stg.entries[0].join.req, stgReq);
  assert.equal(stg.entries[1].join.verdict, "ask");
  assert.equal(stg.entries[1].join.req, unscopedReq);
  const text = renderTimeline(stg);
  assert.equal(text.includes(prodReq), false);
  assert.equal(text.includes("verdict=deny"), false);
  assert.equal(text.includes("prod check"), false);

  const both = await buildTimeline({ memoryPath: memory, auditDir, since, until });
  const stgRow = both.entries.find((entry) => entry.summary === "stg check");
  const prodRow = both.entries.find((entry) => entry.summary === "prod check");
  assert.equal(stgRow.join.req, stgReq);
  assert.equal(stgRow.join.verdict, "allow");
  assert.equal(prodRow.join.req, prodReq);
  assert.equal(prodRow.join.verdict, "deny");

  const pulled = await buildTimeline({ memoryPath: memory, auditDir, incident: INCIDENT, env: "stg" });
  assert.deepEqual(pulled.entries, []);
  const pulledText = renderTimeline(pulled);
  assert.equal(pulledText.includes(prodReq), false);
  assert.equal(pulledText.includes("verdict=deny"), false);
  assert.equal(pulledText.includes("stg check"), false);
});

test("an incident id and an environment name go through acceptId and are not written", async () => {
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-timeline-ids-"));
  const outbox = path.join(memory, "outbox");
  const auditDir = path.join(memory, "audit-unused");
  const marker = "inc_SYNTHETIC-SECRET-MARKER";
  const opaque = "inc_ghp_123456789012345678901234567890123456";
  const shaped = "inc_aaa1aaa1aaa1aaa1aaa1aaa1aa";
  const envMarker = "SYNTHETIC-SECRET-MARKER";
  const run = (args) => spawnSync(process.execPath, ["src/cli.mjs", "journal", "timeline", "--memory", memory, "--outbox", outbox, ...args], {
    cwd: root,
    encoding: "utf8",
    env: { PATH: process.env.PATH, HOME: process.env.HOME, KAFKA_SRE_AUDIT: auditDir },
  });
  const rejected = async (value, args) => {
    const result = run(args);
    assert.notEqual(result.status, 0);
    assert.equal(result.stdout, "");
    assert.equal(result.stdout.includes(value), false);
    assert.equal(result.stderr.includes(value), false);
    await assert.rejects(() => stat(path.join(outbox, "timeline")), { code: "ENOENT" });
    await assert.rejects(() => stat(auditDir), { code: "ENOENT" });
    return result;
  };

  const badIncident = await rejected(marker, ["--incident", marker, "--out", "--json"]);
  assert.match(badIncident.stderr, /--incident is not a valid incident id\./);
  const badOpaque = await rejected(opaque, ["--incident", opaque, "--out", "--json"]);
  assert.match(badOpaque.stderr, /--incident is not a valid incident id\./);
  const badShaped = await rejected(shaped, ["--incident", shaped, "--out", "--json"]);
  assert.match(badShaped.stderr, /--incident is not a valid incident id\./);
  const badEnv = await rejected(envMarker, ["--since", "24h", "--env", envMarker, "--out", "--json"]);
  assert.match(badEnv.stderr, /--env is an environment name\./);

  for (const incident of [marker, opaque, shaped]) {
    await assert.rejects(() => buildTimeline({ memoryPath: memory, auditDir, incident }), (error) => {
      assert.match(error.message, /--incident is not a valid incident id\./);
      assert.equal(error.message.includes(incident), false);
      return true;
    });
  }
  await assert.rejects(() => buildTimeline({ memoryPath: memory, auditDir, env: envMarker, since: at("2026-12-08T00:00:00.000Z") }), (error) => {
    assert.match(error.message, /--env is an environment name\./);
    assert.equal(error.message.includes(envMarker), false);
    return true;
  });
  assert.equal(INCIDENT_ID.test(marker), true);
  assert.equal(INCIDENT_ID.test(shaped), true);
});

test("--out and --json take no value and do not write a timeline file", async () => {
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-timeline-flags-"));
  const outbox = path.join(memory, "outbox");
  const custom = path.join(outbox, "custom.md");
  const jsonFile = path.join(outbox, "custom.json");
  const run = (args) => spawnSync(process.execPath, ["src/cli.mjs", "journal", "timeline", "--memory", memory, "--outbox", outbox, "--incident", INCIDENT, ...args], {
    cwd: root,
    encoding: "utf8",
    env: { PATH: process.env.PATH, HOME: process.env.HOME },
  });
  const refused = async (args, message, leaked) => {
    const result = run(args);
    assert.notEqual(result.status, 0);
    assert.match(result.stderr, message);
    assert.equal(result.stdout, "");
    assert.equal(result.stderr.includes(leaked), false);
    await assert.rejects(() => stat(path.join(outbox, "timeline")), { code: "ENOENT" });
    await assert.rejects(() => stat(custom), { code: "ENOENT" });
    await assert.rejects(() => stat(jsonFile), { code: "ENOENT" });
  };
  await refused(["--out", "false"], /--out takes no value\./, "false");
  await refused(["--out", custom], /--out takes no value\./, custom);
  await refused(["--json", "false"], /--json takes no value\./, "false");
  await refused(["--json", jsonFile], /--json takes no value\./, jsonFile);
});

test("mixed offsets sort by instant and equal instants keep a stable order", async () => {
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-timeline-offsets-"));
  const auditDir = path.join(memory, "audit");
  const tie = "2026-12-08T10:00:00.000Z";
  await mkdir(path.join(memory, "actions", "2026-12"), { recursive: true });
  await mkdir(auditDir, { recursive: true });
  const lines = [
    { at: "2026-12-08T10:00:00.000Z", kind: "triage", source: "cli", environment: "stg", ok: true, summary: "zulu action", correlation_id: "cor_ffffffff" },
    { at: "2026-12-08T11:00:00+01:00", kind: "health", source: "cli", environment: "stg", ok: true, summary: "offset action" },
    { at: "2026-12-08T13:00:00+01:00", kind: "tick", source: "cli", environment: "stg", ok: true, summary: "later action" },
  ];
  await writeFile(path.join(memory, "actions", "2026-12", "log.jsonl"), `${lines.map((row) => JSON.stringify(row)).join("\n")}\n`);
  await writeFile(path.join(memory, "decisions.jsonl"), `${JSON.stringify({
    at: "2026-12-08T12:00:00+02:00", id: "DEC-2026-009", title: "tie decision", decision: "Hold", environment: "stg",
  })}\n`);
  await writeFile(path.join(memory, "acks.jsonl"), `${JSON.stringify({
    at: tie, action: "ack", environment: "stg", key: "cause", label: "tie ack", reason: "known",
  })}\n`);
  await writeFile(path.join(memory, "agent.md"), [
    "# Agent memory",
    "",
    "## 2026-12-08T08:00:00+02:00 [stg]",
    "",
    "early note",
    "",
    "## 2026-12-08T11:00:00+01:00 [stg]",
    "",
    "tie note",
    "",
  ].join("\n"));
  await writeFile(path.join(auditDir, "2026-12.jsonl"), `${JSON.stringify({
    timestamp: "2026-12-08T12:00:00+02:00",
    correlation_id: "cor_ffffffff",
    environment: "stg",
    event: "gate",
    gate: { action: "allow" },
    final_verdict: "allow",
    operator: { decision: "not-asked" },
    request_hash: hashRequest("offset-audit"),
  })}\n`);

  const expected = ["early note", "zulu action", "offset action", "DEC-2026-009: tie decision: Hold", "ack tie ack: known", "tie note", "later action"];
  const first = await buildTimeline({ memoryPath: memory, auditDir, since: at("2026-12-08T00:00:00.000Z") });
  const second = await buildTimeline({ memoryPath: memory, auditDir, since: at("2026-12-08T00:00:00.000Z") });
  assert.deepEqual(first, second);
  assert.deepEqual(first.entries.map((entry) => entry.summary), expected);
  assert.deepEqual(first.entries.map((entry) => entry.source), ["note", "action", "action", "decision", "ack", "note", "action"]);
  assert.equal(first.entries[0].utc, "2026-12-08T06:00:00.000Z");
  for (const entry of first.entries.slice(1, 6)) assert.equal(entry.utc, tie);
  assert.equal(first.entries[6].utc, "2026-12-08T12:00:00.000Z");
  assert.equal(first.entries[1].join.req, reqOf("offset-audit"));
  assert.equal(first.entries[1].join.verdict, "allow");
  const times = first.entries.map((entry) => Date.parse(entry.at));
  assert.deepEqual(times, [...times].sort((left, right) => left - right));
});

test("the timeline reader does not call a model or the network", async () => {
  const source = await readFile(path.join(root, "src", "timeline.mjs"), "utf8");
  assert.equal(/from "\.\/(llm|verifier)/.test(source), false);
  assert.equal(/\bfetch\(/.test(source), false);
});
