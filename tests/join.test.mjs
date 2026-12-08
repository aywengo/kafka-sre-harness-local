import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdir, mkdtemp, readFile, readdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { acceptId, CORRELATION_ID, INCIDENT_ID, buildAuditRecord, newCorrelationId, recordAudit } from "../src/audit.mjs";
import { argvOf, workspace } from "./gitops-fixture.mjs";
import { readLoopJoin, runLoops } from "../src/loops.mjs";
import { appendAction, readJournal } from "../src/memory.mjs";
import { readTriageJoin } from "../src/triage.mjs";
import { startFixture } from "./verifier-fixture.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const NOW = new Date("2026-12-06T08:00:00.000Z");
const CORRELATION = "cor_0123456789abcdef";
const INCIDENT = "inc_demo.042";
const MARKER = "SYNTHETIC-SECRET-MARKER-join";
const OPAQUE = "cor_0123456789abcdef01234567";
const PEM = "-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----";

function run(args, env = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ["src/cli.mjs", ...args], {
      cwd: root,
      env: { PATH: process.env.PATH, ...env },
    });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`timed out\n${stderr}`));
    }, 30000);
    child.on("error", (error) => { clearTimeout(timer); reject(error); });
    child.on("close", (code) => { clearTimeout(timer); resolve({ code, stdout, stderr }); });
  });
}

async function directory(label) {
  return mkdtemp(path.join(tmpdir(), `kafka-sre-join-${label}-`));
}

async function jsonl(file) {
  const text = await readFile(file, "utf8");
  return text.split("\n").filter(Boolean).map((line) => JSON.parse(line));
}

async function actionRows(memory) {
  const months = (await readdir(path.join(memory, "actions"))).filter((name) => /^\d{4}-\d{2}$/.test(name));
  const rows = [];
  for (const month of months) rows.push(...await jsonl(path.join(memory, "actions", month, "log.jsonl")));
  return rows;
}

async function auditRows(dir) {
  const names = (await readdir(dir)).filter((name) => name.endsWith(".jsonl"));
  const rows = [];
  for (const name of names) rows.push(...await jsonl(path.join(dir, name)));
  return rows;
}

function triageArgs(dirs, extra = []) {
  return [
    "triage",
    "--file", "incidents/example-lag.json",
    "--config", "config/clusters.example.json",
    "--no-llm",
    "--outbox", dirs.outbox,
    "--memory", dirs.memory,
    "--audit", dirs.audit,
    "--lock", path.join(dirs.memory, "loop.lock"),
    ...extra,
  ];
}

test("a generated correlation id is 16 hex characters and is not an opaque token", () => {
  const id = newCorrelationId();
  assert.match(id, CORRELATION_ID);
  assert.equal(id.slice(4).length, 16);
  assert.equal(acceptId(id, CORRELATION_ID), id);
  assert.equal(acceptId(INCIDENT, INCIDENT_ID), INCIDENT);
});

test("a missing join id is null and is not withheld; a rejected one is named and not stored", () => {
  const empty = buildAuditRecord({ event: "gate" }, NOW);
  assert.equal(empty.correlation_id, null);
  assert.equal(empty.incident_id, null);
  assert.deepEqual(empty.withheld, []);

  const kept = buildAuditRecord({ event: "gate", correlationId: CORRELATION, incident_id: INCIDENT }, NOW);
  assert.equal(kept.correlation_id, CORRELATION);
  assert.equal(kept.incident_id, INCIDENT);
  assert.deepEqual(kept.withheld, []);

  const bad = [
    ["correlationId", "cor_short", "correlation_id"],
    ["correlation_id", OPAQUE, "correlation_id"],
    ["correlationId", MARKER, "correlation_id"],
    ["correlationId", PEM, "correlation_id"],
    ["incidentId", "INC-2026-042", "incident_id"],
    ["incident_id", `inc_${MARKER}`, "incident_id"],
    ["incidentId", PEM, "incident_id"],
  ];
  for (const [key, value, field] of bad) {
    const record = buildAuditRecord({ event: "gate", [key]: value }, NOW);
    assert.equal(record[field], null, value);
    assert.ok(record.withheld.includes(field), value);
    assert.equal(JSON.stringify(record).includes(value), false, value);
    assert.equal(JSON.stringify(record).includes(MARKER), false, value);
  }
});

test("a v0.1.0 action row and a v0.1.0 audit row with no join ids still parse", async () => {
  const memory = await directory("legacy-action");
  const legacy = {
    at: "2026-11-02T00:00:00.000Z",
    kind: "health",
    source: "cli",
    environment: "demo",
    ok: true,
    summary: "strimzi-health live findings 0",
    ref: "outbox/demo.md",
  };
  await mkdir(path.join(memory, "actions", "2026-11"), { recursive: true });
  await writeFile(path.join(memory, "actions", "2026-11", "log.jsonl"), `${JSON.stringify(legacy)}\n`);
  const rows = await readJournal(path.join(memory, "actions", "2026-11", "log.jsonl"));
  assert.deepEqual(rows, [legacy]);
  assert.equal("correlation_id" in rows[0], false);
  assert.equal("incident_id" in rows[0], false);

  const fresh = await appendAction(memory, { kind: "note", summary: "plain" }, NOW);
  assert.equal("correlation_id" in fresh, false);
  assert.equal("actor" in fresh, false);

  const auditLine = JSON.stringify({
    schema_version: 1,
    timestamp: "2026-11-02T00:00:00.000Z",
    event: "gate",
    source: "cli",
    tool: "gate",
    request_kind: "command",
    request_hash: null,
    environment: "demo",
    environment_matched: true,
    collectors: [],
    gate: { action: "allow", action_class: "read", trust: "read-only", ownership: "fresh", redirect_invariant: null },
    verifier: { called: false, tool: null, verdict: null, claim_status: null, codes: [], rules: [], failure_mode: null },
    judge: { enabled: false, called: false, status: null, verdict: null },
    ontology: { version: "0.1.0", bundle_digest: "sha256:abc" },
    verifier_commit: "abc",
    final_verdict: "allow",
    operator: { decision: "not-asked" },
    withheld: [],
  });
  const parsed = JSON.parse(auditLine);
  assert.equal(parsed.schema_version, 1);
  assert.equal(parsed.event, "gate");
  assert.equal("correlation_id" in parsed, false);
  assert.equal("incident_id" in parsed, false);
});

test("appendAction keeps a valid join and drops an invalid one", async () => {
  const dir = await directory("action");
  const good = await appendAction(dir, {
    kind: "triage",
    summary: "checked",
    correlation_id: CORRELATION,
    incidentId: INCIDENT,
    actor: "operator",
    outcome: "observed",
    target: { cluster: "demo", namespace: "", resource: "topic/events", extra: "ignored" },
    post_check_ref: "outbox/demo/report.md",
  }, NOW);
  assert.equal(good.correlation_id, CORRELATION);
  assert.equal(good.incident_id, INCIDENT);
  assert.equal(good.actor, "operator");
  assert.equal(good.outcome, "observed");
  assert.deepEqual(good.target, { cluster: "demo", resource: "topic/events" });
  assert.equal(good.post_check_ref, "outbox/demo/report.md");

  const bad = await appendAction(dir, {
    kind: "triage",
    summary: "checked",
    correlation_id: OPAQUE,
    incident_id: `inc_${MARKER}`,
    actor: "someone",
    outcome: "resolved",
    target: { cluster: `password=${MARKER}`, namespace: "   " },
    post_check_ref: "/tmp/report.md",
  }, new Date("2026-12-06T09:00:00.000Z"));
  for (const key of ["correlation_id", "incident_id", "actor", "outcome", "post_check_ref"]) {
    assert.equal(key in bad, false, key);
  }
  assert.equal(JSON.stringify(bad.target).includes(MARKER), false);
  assert.equal(bad.target.namespace, undefined);
  const text = JSON.stringify(await actionRows(dir));
  assert.equal(text.includes(MARKER), false);
  assert.equal(text.includes(OPAQUE), false);
  assert.equal(text.includes("/tmp/report.md"), false);
});

test("triage writes the same correlation id into the action log and the audit log", async () => {
  const dirs = { outbox: await directory("triage-out"), memory: await directory("triage-mem"), audit: await directory("triage-audit") };
  const result = await run(triageArgs(dirs, ["--correlation-id", CORRELATION, "--incident-id", INCIDENT]));
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /demo-broker-0/);
  assert.equal(result.stdout.includes(CORRELATION), false);
  assert.equal(result.stdout.includes(INCIDENT), false);
  assert.equal(result.stdout.includes("SHOULD_NOT_APPEAR"), false);
  const [action] = await actionRows(dirs.memory);
  const [audit] = await auditRows(dirs.audit);
  assert.equal(action.correlation_id, CORRELATION);
  assert.equal(audit.correlation_id, CORRELATION);
  assert.equal(action.incident_id, INCIDENT);
  assert.equal(audit.incident_id, INCIDENT);
  assert.equal(action.correlation_id, audit.correlation_id);
});

test("an omitted correlation id is generated once and shared; an invalid one is not replaced", async () => {
  const first = { outbox: await directory("gen-out"), memory: await directory("gen-mem"), audit: await directory("gen-audit") };
  const generated = await run(triageArgs(first));
  assert.equal(generated.code, 0, generated.stderr);
  const [action] = await actionRows(first.memory);
  const [audit] = await auditRows(first.audit);
  assert.match(action.correlation_id, CORRELATION_ID);
  assert.equal(action.correlation_id, audit.correlation_id);
  assert.equal(action.incident_id, undefined);
  assert.equal(audit.incident_id, null);
  assert.equal(generated.stdout.includes(action.correlation_id), false);

  const second = { outbox: await directory("bad-out"), memory: await directory("bad-mem"), audit: await directory("bad-audit") };
  const rejected = await run(triageArgs(second, ["--correlation-id", OPAQUE, "--incident-id", `inc_${MARKER}`]));
  assert.equal(rejected.code, 0, rejected.stderr);
  const [badAction] = await actionRows(second.memory);
  const [badAudit] = await auditRows(second.audit);
  assert.equal(badAction.correlation_id, undefined);
  assert.equal(badAction.incident_id, undefined);
  assert.equal(badAudit.correlation_id, null);
  assert.equal(badAudit.incident_id, null);
  assert.ok(badAudit.withheld.includes("correlation_id"));
  assert.ok(badAudit.withheld.includes("incident_id"));
  const stored = `${JSON.stringify(badAction)}\n${JSON.stringify(badAudit)}\n${rejected.stdout}`;
  assert.equal(stored.includes(OPAQUE), false);
  assert.equal(stored.includes(MARKER), false);
  assert.equal(CORRELATION_ID.test(badAudit.correlation_id ?? ""), false);
});

test("propose writes the same correlation id into the action log and the audit log", async () => {
  const fixture = await startFixture({ kind: "pass" });
  try {
    const w = await workspace("join-propose");
    const memory = await directory("propose-mem");
    const result = await run([
      "propose",
      ...argvOf(w.flags({ "correlation-id": CORRELATION, "incident-id": INCIDENT })),
      "--memory", memory,
      "--lock", path.join(memory, "loop.lock"),
    ], {
      KAFKA_SRE_VERIFIER_URL: fixture.url,
      KAFKA_SRE_VERIFIER_TIMEOUT_MS: "5000",
    });
    assert.equal(result.code, 0, result.stderr);
    assert.equal(result.stdout.includes(CORRELATION), false);
    assert.equal(result.stdout.includes(INCIDENT), false);
    const [action] = await actionRows(memory);
    const [audit] = await auditRows(w.audit);
    assert.equal(action.kind, "propose");
    assert.equal(action.correlation_id, CORRELATION);
    assert.equal(audit.correlation_id, CORRELATION);
    assert.equal(action.incident_id, INCIDENT);
    assert.equal(audit.incident_id, INCIDENT);
    assert.equal(audit.event, "proposal");
  } finally {
    await fixture.close();
  }
});

test("a rejected join id never reaches the audit file", async () => {
  const dir = await directory("audit-file");
  for (const [key, value, field] of [
    ["correlationId", MARKER, "correlation_id"],
    ["incidentId", `inc_${MARKER}`, "incident_id"],
    ["correlationId", PEM, "correlation_id"],
    ["incidentId", PEM, "incident_id"],
    ["correlationId", OPAQUE, "correlation_id"],
  ]) {
    const recorded = await recordAudit(dir, { event: "gate", [key]: value }, NOW);
    assert.equal(recorded.ok, true);
    assert.equal(recorded.record[field], null);
    assert.ok(recorded.record.withheld.includes(field));
  }
  const text = await readFile(path.join(dir, "2026-12.jsonl"), "utf8");
  assert.equal(text.includes(MARKER), false);
  assert.equal(text.includes("BEGIN PRIVATE"), false);
  assert.equal(text.includes(OPAQUE), false);
});

test("triage and loops accept the join flags without putting them in a report", () => {
  assert.deepEqual(readTriageJoin({ "correlation-id": CORRELATION, "incident-id": INCIDENT }), {
    correlationId: CORRELATION,
    incidentId: INCIDENT,
  });
  assert.deepEqual(readLoopJoin({ correlationId: CORRELATION }), {
    correlationId: CORRELATION,
    incidentId: undefined,
  });
});

test("one tick forwards the same join ids to every loop it runs", async () => {
  const seen = [];
  const outcome = await runLoops({
    schedules: [{ id: "stg-health", cluster: "stg", every: "15m" }],
    state: {},
    loopState: { seen: {}, fired: {} },
    now: NOW,
    "correlation-id": CORRELATION,
    "incident-id": INCIDENT,
    run: async (_schedule, ctx) => {
      seen.push(ctx);
      return { cluster: "stg", clusterRead: "live", findings: [], gaps: [] };
    },
    alert: async () => {},
  });
  assert.equal(outcome.results.filter((item) => item.ok).length, 1);
  assert.equal(seen.length, 1);
  assert.equal(seen[0].correlationId, CORRELATION);
  assert.equal(seen[0].incidentId, INCIDENT);
  assert.equal(seen[0].trigger, null);
});
