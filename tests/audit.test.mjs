import assert from "node:assert/strict";
import { execFile, spawn, spawnSync } from "node:child_process";
import { chmod, mkdir, mkdtemp, readFile, readdir, rm, stat, symlink, writeFile } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import { createServer as createNetServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import test, { after } from "node:test";
import { NO_OPTION_EVAL_ENV } from "./option-eval-fixture.mjs";
import { fileURLToPath } from "node:url";
import writeGate from "../.pi/extensions/write-gate.js";
import * as auditModule from "../src/audit.mjs";
import {
  AUDIT_SCHEMA_VERSION,
  MAX_LINE_BYTES,
  appendAudit,
  auditFile,
  buildAuditRecord,
  decisionFields,
  failedReviewFields,
  guardRecord,
  hashRequest,
  hashToolCall,
  recordAudit,
  resolveAuditDir,
  reviewFields,
  serviceFields,
} from "../src/audit.mjs";
import { enforceShell, listEnvironments } from "../src/environments.mjs";
import { gateArgv } from "../src/opencode-boundary.mjs";
import { ownershipRedirect } from "../src/policy.mjs";
import { ONTOLOGY_PIN } from "../src/ontology-pin.mjs";
import { triage } from "../src/triage.mjs";
import { STATIC, VERIFIER_COMMIT, canonicalJson } from "../src/verifier.mjs";
import { startPinnedVerifier } from "./pinned-verifier.mjs";
import { startFixture } from "./verifier-fixture.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const NOW = new Date("2026-12-06T08:00:00Z");
const MARKER = "SYNTHETIC-SECRET-MARKER-aud01";

const made = [];
after(async () => {
  await Promise.all(made.map((dir) => rm(dir, { recursive: true, force: true })));
});

async function temp(prefix = "kafka-sre-audit-") {
  const dir = await mkdtemp(path.join(tmpdir(), prefix));
  made.push(dir);
  return dir;
}

// Every file under a folder, as the lines of every file, parsed.
async function readFiles(dir) {
  const out = [];
  let entries;
  try {
    entries = await readdir(dir, { withFileTypes: true });
  } catch {
    return out;
  }
  for (const entry of entries) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) out.push(...await readFiles(full));
    else out.push({ file: full, text: await readFile(full, "utf8") });
  }
  return out;
}

async function allText(dir) {
  return (await readFiles(dir)).map((item) => item.text).join("");
}

async function records(dir) {
  const lines = (await allText(dir)).split("\n").filter(Boolean);
  return lines.map((line) => JSON.parse(line));
}

const FULL_KEYS = [
  "schema_version", "timestamp", "correlation_id", "incident_id", "event", "source", "tool", "request_kind", "request_hash", "environment",
  "environment_matched", "collectors", "gate", "verifier", "judge", "ontology", "verifier_commit", "service",
  "final_verdict", "operator", "withheld",
];

const ENUMS = {
  event: ["gate", "report", "proposal"],
  source: ["cli", "claude-code", "pi", "opencode"],
  tool: ["gate", "triage", "health", "tick", "propose"],
  request_kind: ["command", "mcp-tool", "file-tool", "incident", "proposal"],
};
const WORDS = ["allow", "ask", "deny", "redirect", "block"];

// A record is the full closed shape or the minimal one, and nothing else.
function assertClosed(record) {
  if (record.withheld?.length === 1 && record.withheld[0] === "record") {
    assert.deepEqual(Object.keys(record), ["schema_version", "timestamp", "event", "request_hash", "withheld"]);
    return;
  }
  assert.deepEqual(Object.keys(record), FULL_KEYS);
  assert.equal(record.schema_version, AUDIT_SCHEMA_VERSION);
  assert.match(record.timestamp, /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/);
  for (const [name, allowed] of Object.entries(ENUMS)) assert.ok(record[name] === null || allowed.includes(record[name]), `${name} ${record[name]}`);
  assert.ok(record.request_hash === null || /^sha256:[0-9a-f]{64}$/.test(record.request_hash));
  assert.deepEqual(Object.keys(record.gate), ["action", "action_class", "trust", "ownership", "redirect_invariant"]);
  assert.ok(record.gate.action === null || WORDS.includes(record.gate.action));
  assert.ok(record.final_verdict === null || WORDS.includes(record.final_verdict));
  assert.deepEqual(Object.keys(record.verifier), ["called", "reviewed", "tool", "verdict", "claim_status", "codes", "rules", "failure_mode"]);
  assert.deepEqual(Object.keys(record.service), ["pin_status", "release_tag", "stale"]);
  assert.deepEqual(Object.keys(record.judge), ["enabled", "called", "status", "verdict"]);
  assert.deepEqual(record.ontology, { version: ONTOLOGY_PIN.version, git_commit: ONTOLOGY_PIN.git_commit, bundle_digest: ONTOLOGY_PIN.bundle_digest });
  assert.equal(record.verifier_commit, VERIFIER_COMMIT);
  assert.ok(["approved", "rejected", "asked", "not-asked"].includes(record.operator.decision));
  assert.ok(Array.isArray(record.withheld) && Array.isArray(record.collectors));
}

// ---- the builder ---------------------------------------------------------------------------------------

test("a record has every field, in a fixed order, with the pinned versions", () => {
  const record = buildAuditRecord({
    event: "gate",
    source: "cli",
    tool: "gate",
    requestKind: "command",
    requestHash: hashRequest("kubectl get pods"),
    environment: ["demo", "stg"],
    environmentMatched: true,
    collectors: ["harness:collector/pods"],
    gate: { action: "deny", actionClass: "write", trust: "read-only", ownership: "fresh", redirectInvariant: "ksre:ownership-invariant/R3" },
    verifier: {
      called: true,
      tool: "check_command",
      verdict: "block",
      claimStatus: "unverified",
      codes: ["ksre:violation-category/forbidden-operation"],
      rules: ["ksre:forbidden-operation/credential-in-arguments"],
      failureMode: "timeout",
    },
    judge: { enabled: true, called: true, status: "warn", verdict: "warn" },
    finalVerdict: "block",
    operator: "rejected",
  }, NOW);
  assert.deepEqual(record, {
    schema_version: 1,
    timestamp: "2026-12-06T08:00:00.000Z",
    correlation_id: null,
    incident_id: null,
    event: "gate",
    source: "cli",
    tool: "gate",
    request_kind: "command",
    request_hash: hashRequest("kubectl get pods"),
    environment: "demo, stg",
    environment_matched: true,
    collectors: ["harness:collector/pods"],
    gate: { action: "deny", action_class: "write", trust: "read-only", ownership: "fresh", redirect_invariant: "ksre:ownership-invariant/R3" },
    verifier: {
      called: true,
      reviewed: false,
      tool: "check_command",
      verdict: "block",
      claim_status: "unverified",
      codes: ["ksre:violation-category/forbidden-operation"],
      rules: ["ksre:forbidden-operation/credential-in-arguments"],
      failure_mode: "timeout",
    },
    judge: { enabled: true, called: true, status: "warn", verdict: "warn" },
    ontology: { version: "0.4.0", git_commit: ONTOLOGY_PIN.git_commit, bundle_digest: ONTOLOGY_PIN.bundle_digest },
    verifier_commit: "9e03b0069d5fb3f791147c8a3d3d2d2713949e93",
    service: { pin_status: null, release_tag: null, stale: false },
    final_verdict: "block",
    operator: { decision: "rejected" },
    withheld: [],
  });
  assertClosed(record);
});

test("an empty input gives the empty value of every field and never throws", () => {
  for (const input of [undefined, null, "text", 42, [], {}]) {
    const record = buildAuditRecord(input, NOW);
    assertClosed(record);
    assert.equal(record.event, null);
    assert.deepEqual(record.collectors, []);
    assert.equal(record.environment, null);
    assert.equal(record.environment_matched, null);
    assert.equal(record.final_verdict, null);
    assert.deepEqual(record.operator, { decision: "not-asked" });
    assert.deepEqual(record.judge, { enabled: false, called: false, status: null, verdict: null });
    assert.deepEqual(record.withheld, []);
  }
  // A clock that is not a date is the real clock, never an exception.
  assert.match(buildAuditRecord({}, "yesterday").timestamp, /^\d{4}-/);
  assert.match(buildAuditRecord({}, new Date("nope")).timestamp, /^\d{4}-/);
  // An input that throws when read leaves the minimal record.
  const hostile = new Proxy({}, { get() { throw new Error("boom"); } });
  assert.deepEqual(buildAuditRecord(hostile, NOW).withheld, ["record"]);
  const circular = {};
  circular.self = circular;
  assertClosed(buildAuditRecord({ event: "gate", gate: circular, verifier: circular }, NOW));
});

test("every closed list is enforced: a value outside it becomes null and is named in withheld", () => {
  const record = buildAuditRecord({
    event: "audit",
    source: "slack",
    tool: "rm",
    requestKind: "text",
    requestHash: "sha256:abc",
    environment: 7,
    environmentMatched: "yes",
    collectors: "pods",
    gate: { action: "unverified", actionClass: "other", trust: "root", ownership: "old", redirectInvariant: "R3" },
    verifier: { called: "true", tool: "run", verdict: "unverified", claimStatus: "maybe", codes: "x", rules: {}, failureMode: "crash" },
    judge: { enabled: 1, called: 0, status: "ok", verdict: "fail" },
    finalVerdict: "unverified",
    operator: "approved-ish",
  }, NOW);
  assertClosed(record);
  assert.equal(record.event, null);
  assert.equal(record.source, null);
  assert.equal(record.tool, null);
  assert.equal(record.request_kind, null);
  assert.equal(record.request_hash, null);
  assert.equal(record.environment, null);
  assert.equal(record.gate.action, null, "unverified is a claim status, never a gate word");
  assert.equal(record.final_verdict, null);
  assert.equal(record.verifier.verdict, null, "unverified is a claim status, never a verdict");
  assert.equal(record.verifier.claim_status, null);
  assert.deepEqual(record.operator, { decision: "not-asked" });
  // environment_matched is not judged when there is no environment to be matched.
  assert.deepEqual([...record.withheld].sort(), [
    "collectors", "environment", "event", "final_verdict", "gate.action", "gate.action_class", "gate.ownership",
    "gate.redirect_invariant", "gate.trust", "judge.called", "judge.enabled", "judge.status", "judge.verdict", "operator.decision", "request_hash",
    "request_kind", "source", "tool", "verifier.called", "verifier.claim_status", "verifier.codes", "verifier.failure_mode", "verifier.rules",
    "verifier.tool", "verifier.verdict",
  ]);
  const matched = buildAuditRecord({ environment: "demo", environmentMatched: "yes" }, NOW);
  assert.deepEqual([matched.environment, matched.environment_matched, matched.withheld], ["demo", null, ["environment_matched"]]);
});

test("the five gate words are the only gate words, and each is accepted", () => {
  for (const word of WORDS) {
    const record = buildAuditRecord({ gate: { action: word }, finalVerdict: word }, NOW);
    assert.equal(record.gate.action, word);
    assert.equal(record.final_verdict, word);
    assert.deepEqual(record.withheld, []);
  }
  for (const word of ["unverified", "pass", "repair", "escalate", "warn", "skip", "Allow", ""]) {
    const record = buildAuditRecord({ gate: { action: word }, finalVerdict: word }, NOW);
    assert.equal(record.gate.action, null, word);
    assert.equal(record.final_verdict, null, word);
  }
  for (const word of ["pass", "repair", "block", "escalate"]) assert.equal(buildAuditRecord({ verifier: { verdict: word } }, NOW).verifier.verdict, word);
  for (const word of ["pass", "warn", "escalate"]) assert.equal(buildAuditRecord({ judge: { verdict: word } }, NOW).judge.verdict, word);
  for (const word of ["not-evaluated", "not-enabled", "deterministic-result-invalid", "not-reviewed", "pass", "warn", "escalate", "failed", "unverified-judge"]) {
    assert.equal(buildAuditRecord({ judge: { status: word } }, NOW).judge.status, word);
  }
});

test("no free text gets in: unknown fields are ignored and ids must match their patterns", () => {
  const record = buildAuditRecord({
    event: "gate",
    command: "kubectl get pods --token hunter2hunter2",
    reason: "The command carries a token.",
    message: "free text",
    summary: "free text",
    gate: { action: "deny", reason: "free text", message: "free text" },
    verifier: {
      called: true,
      reason: "Verifier verdict block.",
      codes: ["ksre:violation-category/secret-exposure", "The command held a password", "ksre:violation-category/abcdef0123456789abcdef0123456789"],
      rules: ["verifier:rule/evaluation-error", "free text rule", "ksre:x/AKIAABCDEFGHIJKLMNOP"],
    },
    collectors: ["harness:collector/pods", "pods", "harness:collector/Pods", "harness:collector/a b"],
    environment: "demo, a long name with spaces, stg",
  }, NOW);
  assertClosed(record);
  assert.deepEqual(record.verifier.codes, ["ksre:violation-category/secret-exposure"]);
  assert.deepEqual(record.verifier.rules, ["verifier:rule/evaluation-error"]);
  assert.deepEqual(record.collectors, ["harness:collector/pods"]);
  assert.equal(record.environment, "demo, stg");
  for (const name of ["verifier.codes", "verifier.rules", "collectors", "environment"]) assert.ok(record.withheld.includes(name), name);
  const line = JSON.stringify(record);
  for (const text of ["hunter2", "free text", "carries a token", "kubectl", "reason", "message", "summary"]) assert.equal(line.includes(text), false, text);
});

test("lists are capped, and a long environment list is cut", () => {
  const collectors = Array.from({ length: 60 }, (_, index) => `harness:collector/part-${index}`);
  const rules = Array.from({ length: 20 }, (_, index) => `verifier:rule/rule-${index}`);
  const names = Array.from({ length: 12 }, (_, index) => `env-${index}`);
  const record = buildAuditRecord({ collectors, verifier: { rules }, environment: names, environmentMatched: false }, NOW);
  assert.equal(record.collectors.length, 50);
  assert.equal(record.verifier.rules.length, 12);
  assert.equal(record.environment.split(", ").length, 8);
  assert.equal(record.environment_matched, false);
  for (const name of ["collectors", "verifier.rules", "environment"]) assert.ok(record.withheld.includes(name), name);
  assert.ok(Buffer.byteLength(JSON.stringify(record)) <= MAX_LINE_BYTES);
});

test("a marker, a PEM header, a value the scrubber changes, or a long line leaves only the minimal record", () => {
  const hash = hashRequest("x");
  const base = buildAuditRecord({ event: "gate", requestHash: hash }, NOW);
  assert.deepEqual(guardRecord(base), base, "a clean record passes through");
  for (const [label, change] of [
    ["a marker", { environment: MARKER }],
    ["a PEM header", { environment: "-----BEGIN PRIVATE KEY-----" }],
    ["a value the scrubber changes", { environment: "password=hunter2" }],
    ["a long line", { environment: "x".repeat(MAX_LINE_BYTES) }],
  ]) {
    const guarded = guardRecord({ ...base, ...change });
    assert.deepEqual(guarded, { schema_version: 1, timestamp: base.timestamp, event: "gate", request_hash: hash, withheld: ["record"] }, label);
    assertClosed(guarded);
  }
});

test("a marker or a secret in any field never reaches the line, and the field is withheld", () => {
  const record = buildAuditRecord({
    event: "gate",
    requestHash: hashRequest("x"),
    environment: [`demo-${MARKER}`, "stg"],
    gate: { redirectInvariant: `ksre:ownership-invariant/${MARKER}` },
    verifier: {
      called: true,
      codes: [`ksre:violation-category/${MARKER}`, "ksre:violation-category/unsupported-claim"],
      rules: [`ksre:x/${MARKER}`, `verifier:rule/${MARKER}`, "verifier:rule/unsupported-claim"],
    },
    collectors: [`harness:collector/${MARKER}`],
  }, NOW);
  assertClosed(record);
  assert.equal(JSON.stringify(record).includes("SYNTHETIC-SECRET-MARKER"), false);
  assert.equal(record.environment, "stg");
  assert.deepEqual(record.verifier.codes, ["ksre:violation-category/unsupported-claim"]);
  assert.deepEqual(record.verifier.rules, ["verifier:rule/unsupported-claim"]);
  for (const name of ["environment", "gate.redirect_invariant", "verifier.codes", "verifier.rules", "collectors"]) assert.ok(record.withheld.includes(name), name);
});

test("hashRequest is the SHA-256 of the text, or of the key-sorted JSON, and nothing else is kept", () => {
  assert.equal(hashRequest(""), "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
  assert.equal(hashRequest("abc"), "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
  assert.equal(hashRequest({ b: 1, a: { d: 2, c: 3 } }), hashRequest({ a: { c: 3, d: 2 }, b: 1 }), "key order does not matter");
  assert.equal(hashRequest({ a: 1 }), hashRequest(canonicalJson({ a: 1 })), "an object is hashed as its canonical JSON");
  assert.notEqual(hashRequest({ a: 1 }), hashRequest({ a: 2 }));
  assert.equal(hashToolCall("mcp__x__y", { b: 1, a: 2 }), hashToolCall("mcp__x__y", { a: 2, b: 1 }));
  assert.notEqual(hashToolCall("mcp__x__y", { a: 1 }), hashToolCall("mcp__x__z", { a: 1 }));
  assert.match(hashRequest({ é: "ü" }), /^sha256:[0-9a-f]{64}$/);
});

test("decisionFields and reviewFields read only the closed parts of what a decision point has", () => {
  const decision = enforceShell("kubectl --context ro-ctx delete pod x -n kafka", [
    { name: "ro", trust: "read-only", kubeContext: "ro-ctx", namespace: "kafka", ownership: { verifiedAt: NOW.toISOString(), gitopsManaged: false, maxAgeDays: 30 } },
  ], { now: NOW });
  assert.equal(decision.action, "deny");
  const fields = decisionFields(decision);
  assert.deepEqual(fields, {
    environment: ["ro"],
    environmentMatched: true,
    gate: { action: "deny", actionClass: "destructive", trust: "read-only", ownership: "fresh", redirectInvariant: undefined },
  });
  const unmatched = decisionFields({ action: "deny", environment: "unmatched (a, b)" });
  assert.deepEqual([unmatched.environment, unmatched.environmentMatched], [["a", "b"], false]);
  assert.deepEqual(decisionFields(undefined).environment, []);
  assert.equal(decisionFields({ action: "allow" }).environmentMatched, null);

  assert.deepEqual(reviewFields(undefined), { called: false, reviewed: false });
  assert.deepEqual(reviewFields({ checked: false, execute: true }), { called: false, reviewed: false });
  assert.equal(reviewFields({ checked: true, sent: false, verdict: "block", envelope: { tool: "check_command" } }).called, false);
  assert.equal(reviewFields({ checked: true, sent: false, verdict: "block", envelope: { tool: "check_command" } }).reviewed, true);
  assert.equal(reviewFields({ checked: true, sent: true, verdict: "pass", envelope: { tool: "check_command" } }).called, true);
  assert.deepEqual(serviceFields(undefined), { pin_status: null, release_tag: null, stale: false });
  assert.deepEqual(serviceFields({ service: { pin_status: "unreleased-commit", release_tag: null, stale: true } }), { pin_status: "unreleased-commit", release_tag: null, stale: true });
  const failed = buildAuditRecord({ verifier: failedReviewFields() }, NOW).verifier;
  assert.deepEqual(failed, {
    called: false,
    reviewed: true,
    tool: "check_command",
    verdict: "block",
    claim_status: "unverified",
    codes: ["ksre:violation-category/verifier-failure"],
    rules: ["verifier:rule/evaluation-error"],
    failure_mode: "malformed-reply",
  });
});

// ---- the file --------------------------------------------------------------------------------------------

test("the month file comes from the UTC timestamp, whatever the local zone is", async () => {
  assert.equal(path.basename(auditFile("d", new Date("2026-11-30T23:59:59.999Z"))), "2026-11.jsonl");
  assert.equal(path.basename(auditFile("d", new Date("2026-12-01T00:00:00.000Z"))), "2026-12.jsonl");
  assert.equal(path.basename(auditFile("d", new Date("2026-12-31T23:30:00-05:00"))), "2027-01.jsonl", "an offset time is read as the UTC instant");
  assert.equal(path.basename(auditFile("d", new Date("2027-01-01T00:00:00.000Z"))), "2027-01.jsonl");
  const script = `
    const { auditFile } = await import(${JSON.stringify(new URL("../src/audit.mjs", import.meta.url).href)});
    process.stdout.write([
      auditFile("d", new Date("2026-11-30T23:00:00Z")),
      auditFile("d", new Date("2026-12-31T23:59:59Z")),
      auditFile("d", new Date("2027-01-01T00:30:00Z")),
    ].join("\\n"));
  `;
  // One zone far ahead of UTC and one far behind: a local month would show in the name.
  for (const zone of ["Pacific/Kiritimati", "Pacific/Pago_Pago"]) {
    const run = spawnSync(process.execPath, ["--input-type=module", "-e", script], { env: { PATH: process.env.PATH, TZ: zone }, encoding: "utf8" });
    assert.equal(run.status, 0, run.stderr);
    assert.deepEqual(run.stdout.split("\n").map((file) => path.basename(file)), ["2026-11.jsonl", "2026-12.jsonl", "2027-01.jsonl"], zone);
  }
  // The written record lands in the UTC month file too.
  const dir = await temp();
  await appendAudit(dir, { event: "gate" }, new Date("2026-12-31T23:30:00-05:00"));
  assert.deepEqual(await readdir(dir), ["2027-01.jsonl"]);
});

test("two appends are two lines, and the first line's bytes do not change", async () => {
  const dir = path.join(await temp(), "audit");
  const first = await appendAudit(dir, { event: "gate", source: "cli", requestHash: hashRequest("one") }, NOW);
  const file = auditFile(dir, NOW);
  const afterFirst = await readFile(file);
  const second = await appendAudit(dir, { event: "report", source: "cli", requestHash: hashRequest("two") }, new Date("2026-12-06T09:00:00Z"));
  const afterSecond = await readFile(file);
  assert.deepEqual(afterSecond.subarray(0, afterFirst.length), afterFirst, "the first line is the same bytes");
  const lines = afterSecond.toString("utf8").split("\n");
  assert.equal(lines.length, 3, "two lines and the end of the file");
  assert.equal(lines[2], "");
  assert.deepEqual(JSON.parse(lines[0]), first);
  assert.deepEqual(JSON.parse(lines[1]), second);
  assert.equal(lines[0].includes("\n"), false);
  assert.equal(first.request_hash === second.request_hash, false);
});

test("the folder is private (0700) and the file is private (0600)", async () => {
  const base = await temp();
  const dir = path.join(base, "outbox", "audit");
  await appendAudit(dir, { event: "gate" }, NOW);
  assert.equal((await stat(dir)).mode & 0o777, 0o700);
  assert.equal((await stat(auditFile(dir, NOW))).mode & 0o777, 0o600);
});

test("a folder that cannot be written is ok: false from recordAudit, and an error from appendAudit", async () => {
  const base = await temp();
  const blocker = path.join(base, "file");
  await writeFile(blocker, "x");
  const bad = path.join(blocker, "audit");
  const result = await recordAudit(bad, { event: "gate", requestHash: hashRequest("x") }, NOW);
  assert.equal(result.ok, false);
  assertClosed(result.record);
  await assert.rejects(() => appendAudit(bad, { event: "gate" }, NOW));
  for (const dir of [undefined, null, "", 7]) assert.equal((await recordAudit(dir, { event: "gate" }, NOW)).ok, false);
  const good = await recordAudit(path.join(base, "good"), { event: "gate" }, NOW);
  assert.equal(good.ok, true);
});

// A named pipe at the path. On win32 there is no mkfifo, so a directory stands in; anywhere else a missing
// mkfifo fails the test, so a pipe case is never quietly replaced by the directory case (it has its own test).
async function notAFile(file) {
  const failure = await new Promise((resolve) => {
    execFile("mkfifo", [file], (error) => resolve(error ?? null));
  });
  if (!failure) return "fifo";
  if (process.platform !== "win32") assert.fail(`mkfifo could not make a named pipe, so the pipe case cannot run: ${failure.message}`);
  await mkdir(file);
  return "directory";
}

test("a named pipe or a directory where the month file should be is not written and does not block", async () => {
  const dir = path.join(await temp(), "audit");
  await mkdir(dir, { mode: 0o700 });
  const file = auditFile(dir, NOW);
  const kind = await notAFile(file);
  const started = Date.now();
  const result = await recordAudit(dir, { event: "gate", requestHash: hashRequest("x") }, NOW);
  assert.equal(result.ok, false, kind);
  assertClosed(result.record);
  assert.ok(Date.now() - started < 1500, `${kind} settled quickly`);
  await assert.rejects(() => appendAudit(dir, { event: "gate" }, NOW));
  assert.equal((await stat(file)).isFile(), false, "nothing replaced it");
});

test("a directory at the month path is not written", async () => {
  const dir = path.join(await temp(), "audit");
  await mkdir(auditFile(dir, NOW), { recursive: true });
  const result = await recordAudit(dir, { event: "gate" }, NOW);
  assert.equal(result.ok, false);
  assert.deepEqual(await readdir(auditFile(dir, NOW)), []);
});

test("a symlink at the month path is not followed", async () => {
  const base = await temp();
  const dir = path.join(base, "audit");
  await mkdir(dir, { mode: 0o700 });
  const outside = path.join(base, "outside.jsonl");
  await writeFile(outside, "");
  await symlink(outside, auditFile(dir, NOW));
  const result = await recordAudit(dir, { event: "gate" }, NOW);
  assert.equal(result.ok, false);
  assert.equal(await readFile(outside, "utf8"), "", "the target stays empty");
  // A link that points at nothing is not created through either.
  const missing = path.join(base, "missing.jsonl");
  const other = path.join(base, "audit2");
  await mkdir(other, { mode: 0o700 });
  await symlink(missing, auditFile(other, NOW));
  assert.equal((await recordAudit(other, { event: "gate" }, NOW)).ok, false);
  await assert.rejects(() => stat(missing));
});

test("gate gives the same word and exit code when the month file is a pipe or a directory", async () => {
  const config = await writeConfig(standardEnvironments());
  const base = await temp();
  const bad = path.join(base, "bad");
  await mkdir(bad, { mode: 0o700 });
  await notAFile(auditFile(bad, new Date()));
  for (const command of [READ, WRITE_DENIED, WRITE_ASK]) {
    const good = await cliGate(config, path.join(base, "good"), [command]);
    const started = Date.now();
    const stuck = await cliGate(config, bad, [command]);
    assert.equal(stuck.stdout, good.stdout, command);
    assert.equal(stuck.code, good.code, command);
    assert.equal(stuck.stderr, "audit: not written\n");
    assert.ok(Date.now() - started < 30000);
  }
});

test("recordAudit gives up after its bound when a write never returns, and a write that returns is ok", async () => {
  const started = Date.now();
  const hung = await recordAudit("d", { event: "gate", requestHash: hashRequest("x") }, NOW, { timeoutMs: 40, write: () => new Promise(() => undefined) });
  assert.equal(hung.ok, false);
  assertClosed(hung.record);
  assert.ok(Date.now() - started < 1500, "the bound was the wait");
  const failing = await recordAudit("d", { event: "gate" }, NOW, { timeoutMs: 40, write: async () => { throw new Error("no"); } });
  assert.equal(failing.ok, false);
  const fine = await recordAudit("d", { event: "gate" }, NOW, { timeoutMs: 40, write: async () => undefined });
  assert.equal(fine.ok, true);
  // The timer is cleared when the write settles, so nothing fires later.
  await new Promise((resolve) => setTimeout(resolve, 120));
  const throwing = await recordAudit("d", { event: "gate" }, NOW, { write: () => { throw new Error("sync"); } });
  assert.equal(throwing.ok, false);
});

test("the hook ends within the bound when the month file is a pipe, and its answer is unchanged", async () => {
  const config = await writeConfig(standardEnvironments());
  const pass = await startFixture({ kind: "pass" });
  try {
    const base = await temp();
    const bad = path.join(base, "bad");
    await mkdir(bad, { mode: 0o700 });
    await notAFile(auditFile(bad, new Date()));
    for (const event of [bash(READ), bash(WRITE_DENIED), bash(WRITE_ASK)]) {
      const good = await hook(config, pass.url, path.join(base, "good"), event);
      const started = Date.now();
      const stuck = await hook(config, pass.url, bad, event);
      assert.equal(stuck.stdout, good.stdout, JSON.stringify(event));
      assert.equal(stuck.code, good.code);
      assert.ok(Date.now() - started < 15000);
    }
  } finally {
    await pass.close();
  }
});

test("resolveAuditDir: the flag, then KAFKA_SRE_AUDIT, then <outbox>/audit, then <root>/outbox/audit", () => {
  const env = { KAFKA_SRE_AUDIT: "/from/env" };
  assert.equal(resolveAuditDir({ flag: "/from/flag", env, outbox: "/o", root: "/r" }), "/from/flag");
  assert.equal(resolveAuditDir({ env, outbox: "/o", root: "/r" }), "/from/env");
  assert.equal(resolveAuditDir({ env: {}, outbox: "/o", root: "/r" }), path.join("/o", "audit"));
  assert.equal(resolveAuditDir({ env: {}, root: "/r" }), path.join("/r", "outbox", "audit"));
  assert.equal(resolveAuditDir({ flag: true, env: { KAFKA_SRE_AUDIT: "" }, root: "/r" }), path.join("/r", "outbox", "audit"), "a bare flag and an empty variable are not a folder");
  assert.equal(resolveAuditDir({ env: {} }), null);
  assert.equal(resolveAuditDir({ flag: "rel" }), path.resolve("rel"));
});

test("the module has no way to rewrite, truncate, rename or delete an audit file", async () => {
  const names = Object.keys(auditModule).sort();
  assert.deepEqual(names, [
    "AUDIT_SCHEMA_VERSION", "CORRELATION_ID", "ENV_NAME", "EVENTS", "GATE_WORDS", "INCIDENT_ID", "JUDGE_STATUSES", "MAX_LINE_BYTES", "OPERATOR_DECISIONS", "REQUEST_KINDS", "SOURCES", "TOOLS",
    "acceptId", "appendAudit", "auditFile", "buildAuditRecord", "decisionFields", "failedReviewFields", "guardRecord", "hashRequest", "hashToolCall",
    "newCorrelationId", "recordAudit", "resolveAuditDir", "reviewFields", "serviceFields",
  ]);
  const text = await readFile(path.join(root, "src", "audit.mjs"), "utf8");
  const fsImports = [...text.matchAll(/import \{([^}]*)\} from "node:fs(?:\/promises)?"/g)].flatMap((match) => match[1].split(",").map((name) => name.trim()));
  assert.deepEqual(fsImports.sort(), ["constants", "mkdir", "open"]);
  assert.equal(/createWriteStream|writeFileSync|openSync/.test(text), false);
  assert.deepEqual([...auditModule.GATE_WORDS], WORDS, "the five gate words, and no sixth");
});

// ---- the entry points ------------------------------------------------------------------------------------

function runNode(args, { input = "", env = {}, cwd = root, timeoutMs = 60000 } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, args, { cwd, env: { PATH: process.env.PATH, ...NO_OPTION_EVAL_ENV, ...env }, stdio: ["pipe", "pipe", "pipe"] });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`${args.join(" ").slice(0, 100)} timed out\n${stderr}`));
    }, timeoutMs);
    child.on("error", (error) => { clearTimeout(timer); reject(error); });
    child.on("close", (code) => { clearTimeout(timer); resolve({ code, stdout, stderr }); });
    child.stdin.on("error", () => undefined);
    child.stdin.end(input);
  });
}

const fresh = () => new Date().toISOString();
const OWNED = () => ({ verifiedAt: fresh(), gitopsManaged: false });

async function writeConfig(environments) {
  const dir = await temp("kafka-sre-audit-config-");
  const file = path.join(dir, "clusters.json");
  await writeFile(file, JSON.stringify({ environments }), "utf8");
  return file;
}

// ro refuses a write, ask puts it to the operator, gitops redirects a Strimzi change.
function standardEnvironments() {
  return [
    { name: "ro", trust: "read-only", kubeContext: "ro-ctx", namespace: "kafka", kafka: "demo", bootstrapServers: ["ro-bootstrap:9092"], ownership: OWNED() },
    { name: "asks", trust: "ask", kubeContext: "ask-ctx", namespace: "kafka", ownership: OWNED() },
    { name: "gitops", trust: "ask", kubeContext: "gitops-ctx", namespace: "kafka", ownership: { verifiedAt: fresh(), gitopsManaged: true, gitopsController: "argocd" } },
  ];
}

const READ = "kubectl --context ro-ctx get pods -n kafka";
const WRITE_DENIED = "kubectl --context ro-ctx delete pod x -n kafka";
const WRITE_ASK = "kubectl --context ask-ctx annotate pod x a=b -n kafka";
const REDIRECTED = "kubectl --context gitops-ctx patch kafka demo --type merge -p {} -n kafka";

// The CLI keeps a log of what it ran in its memory folder. That folder is not an audit folder.
const MEMORY = await temp("kafka-sre-audit-memory-");

function cliGate(config, audit, words, extra = []) {
  return runNode(["src/cli.mjs", "gate", "--config", config, "--audit", audit, "--memory", MEMORY, ...extra, "--", ...words], { env: {} });
}

test("gate on the CLI writes one record and leaves its output and exit code alone", async () => {
  const config = await writeConfig(standardEnvironments());
  const base = await temp();
  const audit = path.join(base, "audit");
  const cases = [
    [READ, "allow", 0],
    [WRITE_DENIED, "deny", 1],
    [WRITE_ASK, "ask", 1],
    [REDIRECTED, "redirect", 1],
    ["kubectl --context ro-ctx get secret x -n kafka", "block", 1],
  ];
  let seen = 0;
  for (const [command, word, code] of cases) {
    const result = await cliGate(config, audit, [command]);
    assert.equal(result.code, code, command);
    assert.match(result.stdout, new RegExp(`^${word}: `), command);
    assert.equal(result.stderr, "", "nothing is said about the audit when it is written");
    const all = await records(audit);
    assert.equal(all.length, seen + 1, `${command} wrote one record`);
    const record = all[seen];
    seen += 1;
    assertClosed(record);
    assert.deepEqual([record.event, record.source, record.tool, record.request_kind], ["gate", "cli", "gate", "command"]);
    assert.equal(record.request_hash, hashRequest(command));
    assert.equal(record.gate.action, word);
    assert.equal(record.final_verdict, word);
    assert.equal(record.verifier.called, false);
    assert.deepEqual(record.operator, { decision: "not-asked" });
  }
  const all = await records(audit);
  assert.deepEqual([all[1].environment, all[1].environment_matched, all[1].gate.trust, all[1].gate.ownership, all[1].gate.action_class], ["ro", true, "read-only", "fresh", "destructive"]);
  assert.equal(all[3].gate.redirect_invariant, "ksre:ownership-invariant/R3");
  assert.equal(all[3].environment, "gitops");
  assert.deepEqual([all[4].gate.trust, all[4].gate.action_class], [null, null], "a block says nothing of trust");
  // The words keep their boundaries as before, and the same command hashes the same.
  const argv = await cliGate(config, audit, READ.split(" "));
  assert.match(argv.stdout, /^allow: /);
  assert.equal((await records(audit)).at(-1).request_hash, hashRequest(READ));
});

test("a failed audit write changes neither the output nor the exit code of gate", async () => {
  const config = await writeConfig(standardEnvironments());
  const base = await temp();
  const blocker = path.join(base, "file");
  await writeFile(blocker, "x");
  for (const command of [READ, WRITE_DENIED, WRITE_ASK]) {
    const good = await cliGate(config, path.join(base, "good"), [command]);
    const bad = await cliGate(config, path.join(blocker, "audit"), [command]);
    assert.equal(bad.stdout, good.stdout, command);
    assert.equal(bad.code, good.code, command);
    assert.equal(good.stderr, "");
    assert.equal(bad.stderr, "audit: not written\n");
  }
});

test("--audit and KAFKA_SRE_AUDIT choose the folder, and the outbox is the default for the CLI", async () => {
  const config = await writeConfig(standardEnvironments());
  const base = await temp();
  const outbox = path.join(base, "outbox");
  const viaOutbox = await runNode(["src/cli.mjs", "gate", "--config", config, "--outbox", outbox, "--memory", path.join(base, "m1"), "--", READ], { env: {} });
  assert.equal(viaOutbox.code, 0);
  assert.equal((await records(path.join(outbox, "audit"))).length, 1);
  const viaEnv = await runNode(["src/cli.mjs", "gate", "--config", config, "--outbox", outbox, "--memory", path.join(base, "m2"), "--", READ], { env: { KAFKA_SRE_AUDIT: path.join(base, "from-env") } });
  assert.equal(viaEnv.code, 0);
  assert.equal((await records(path.join(base, "from-env"))).length, 1);
  assert.equal((await records(path.join(outbox, "audit"))).length, 1, "the variable took the record away from the outbox");
  const viaFlag = await runNode(["src/cli.mjs", "gate", "--config", config, "--audit", path.join(base, "from-flag"), "--memory", path.join(base, "m3"), "--", READ], { env: { KAFKA_SRE_AUDIT: path.join(base, "from-env") } });
  assert.equal(viaFlag.code, 0);
  assert.equal((await records(path.join(base, "from-flag"))).length, 1, "the flag wins over the variable");
});

// A string is the hook's raw input. Anything else is the event, as JSON.
async function hook(config, url, audit, event, extra = {}) {
  return runNode(["scripts/claude-gate.mjs"], {
    input: typeof event === "string" ? event : JSON.stringify(event),
    env: { KAFKA_SRE_CONFIG: config, KAFKA_SRE_VERIFIER_URL: url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "5000", KAFKA_SRE_AUDIT: audit, ...extra },
  });
}

const bash = (command) => ({ tool_name: "Bash", tool_input: { command } });

test("the Claude Code hook records a refusal, an ask, a verifier check and an MCP call, and skips what it has no opinion on", async () => {
  const config = await writeConfig(standardEnvironments());
  const pass = await startFixture({ kind: "pass" });
  const block = await startFixture({
    kind: "scripted",
    verdict: "block",
    claim: "observed",
    violations: [{ code: "ksre:violation-category/unsupported-claim", category: "ksre:violation-category/unsupported-claim", rule: "verifier:rule/unsupported-claim", message: "Not supported." }],
  });
  try {
    const audit = path.join(await temp(), "audit");
    const call = async (event, url = pass.url) => {
      const before = (await records(audit)).length;
      const result = await hook(config, url, audit, event);
      assert.equal(result.code, 0, result.stderr);
      assert.equal(result.stderr, "");
      return { result, added: (await records(audit)).slice(before) };
    };

    // Nothing for a plain command the gate has no opinion on, a Read, or a Bash that is not a gated tool.
    assert.deepEqual((await call(bash("ls -la"))).added, []);
    assert.deepEqual((await call({ tool_name: "Read", tool_input: { file_path: "x" } })).added, []);
    assert.deepEqual((await call({ tool_name: "Edit", tool_input: { file_path: "x" } })).added, []);

    // A read that the verifier checked and passed: a record, and the hook says nothing.
    const read = await call(bash(READ));
    assert.equal(read.result.stdout, "");
    assert.equal(read.added.length, 1);
    assert.deepEqual([read.added[0].source, read.added[0].gate.action, read.added[0].final_verdict, read.added[0].verifier.called, read.added[0].verifier.reviewed, read.added[0].verifier.verdict, read.added[0].verifier.tool], ["claude-code", "allow", "allow", true, true, "pass", "check_command"]);
    assert.equal(read.added[0].service.stale, false);
    assert.equal(read.added[0].service.pin_status, "unreleased-commit");
    assert.equal(read.added[0].verifier_commit, VERIFIER_COMMIT);

    // A refusal.
    const denied = await call(bash(WRITE_DENIED));
    assert.equal(JSON.parse(denied.result.stdout).hookSpecificOutput.permissionDecision, "deny");
    assert.deepEqual([denied.added[0].gate.action, denied.added[0].final_verdict, denied.added[0].environment, denied.added[0].operator.decision], ["deny", "deny", "ro", "not-asked"]);
    assert.equal(denied.added[0].verifier.called, false);

    // An ask is put to the operator by Claude Code, whose answer the hook does not see.
    const asked = await call(bash(WRITE_ASK));
    assert.equal(JSON.parse(asked.result.stdout).hookSpecificOutput.permissionDecision, "ask");
    assert.deepEqual([asked.added[0].gate.action, asked.added[0].final_verdict, asked.added[0].operator.decision, asked.added[0].verifier.verdict], ["ask", "ask", "asked", "pass"]);

    // The gate's own word survives the hook's two-word answer.
    const redirected = await call(bash(REDIRECTED));
    assert.equal(JSON.parse(redirected.result.stdout).hookSpecificOutput.permissionDecision, "deny");
    assert.deepEqual([redirected.added[0].gate.action, redirected.added[0].final_verdict, redirected.added[0].gate.redirect_invariant], ["redirect", "redirect", "ksre:ownership-invariant/R3"]);

    // The verifier refuses what the gate allowed.
    const blocked = await call(bash(READ), block.url);
    assert.match(JSON.parse(blocked.result.stdout).hookSpecificOutput.permissionDecisionReason, /^Kafka SRE verifier: /);
    assert.deepEqual([blocked.added[0].gate.action, blocked.added[0].final_verdict, blocked.added[0].verifier.verdict, blocked.added[0].verifier.codes, blocked.added[0].verifier.rules, blocked.added[0].verifier.claim_status], [
      "allow", "block", "block", ["ksre:violation-category/unsupported-claim"], ["verifier:rule/unsupported-claim"], "observed",
    ]);

    // A verifier that cannot be reached is a fail-closed block.
    const down = await call(bash(READ), "http://127.0.0.1:1");
    assert.equal(down.added[0].final_verdict, "block");
    assert.equal(down.added[0].verifier.failure_mode, "timeout");

    // An MCP call is recorded even when it is allowed, hashed as its name plus canonical arguments.
    const input = { subject: "orders-value", b: 1, a: 2 };
    const mcp = await call({ tool_name: "mcp__schema-registry__get_subjects", tool_input: input });
    assert.equal(mcp.result.stdout, "");
    assert.deepEqual([mcp.added[0].request_kind, mcp.added[0].gate.action, mcp.added[0].final_verdict], ["mcp-tool", "allow", "allow"]);
    assert.equal(mcp.added[0].request_hash, hashToolCall("mcp__schema-registry__get_subjects", { a: 2, b: 1, subject: "orders-value" }));

    // An environments file that cannot be read is a refusal of the gate itself.
    const broken = path.join(await temp(), "broken.json");
    await writeFile(broken, "{ nope");
    const refused = await hook(broken, pass.url, audit, bash(READ));
    assert.equal(JSON.parse(refused.stdout).hookSpecificOutput.permissionDecision, "deny");
    const refusedRecords = (await records(audit)).slice(7);
    assert.equal(refusedRecords.length, 1);
    assert.deepEqual([refusedRecords[0].gate.action, refusedRecords[0].final_verdict, refusedRecords[0].environment], ["deny", "deny", null]);

    // An event that is not JSON cannot be read at all: it is denied, and there is no request to record.
    const garbage = await hook(config, pass.url, audit, "not json");
    assert.equal(JSON.parse(garbage.stdout).hookSpecificOutput.permissionDecision, "deny");
    assert.equal((await records(audit)).length, 8, "an unreadable event leaves no record");
    for (const record of await records(audit)) assertClosed(record);
  } finally {
    await pass.close();
    await block.close();
  }
});

test("a failed audit write changes neither the answer nor the exit code of the hook", async () => {
  const config = await writeConfig(standardEnvironments());
  const pass = await startFixture({ kind: "pass" });
  try {
    const base = await temp();
    const blocker = path.join(base, "file");
    await writeFile(blocker, "x");
    const events = [bash(READ), bash(WRITE_DENIED), bash(WRITE_ASK), bash("ls"), { tool_name: "mcp__schema-registry__get_subjects", tool_input: {} }, "not json"];
    for (const event of events) {
      const good = await hook(config, pass.url, path.join(base, "good"), event);
      const bad = await hook(config, pass.url, path.join(blocker, "audit"), event);
      assert.equal(bad.stdout, good.stdout, JSON.stringify(event));
      assert.equal(bad.code, good.code);
    }
  } finally {
    await pass.close();
  }
});

test("the Claude Code hook's answer is the line it always was, and an ask adds only its Risk and Solves lines", async () => {
  const environments = standardEnvironments();
  const config = await writeConfig(environments);
  const pass = await startFixture({ kind: "pass" });
  try {
    const base = await temp();
    const audit = path.join(base, "audit");
    // A file that is not there: the scorer uses its rules, with no backend.
    const scoring = { KAFKA_SRE_OPTION_EVAL_CONFIG: path.join(base, "option-eval.json") };
    for (const [command, word] of [[WRITE_DENIED, "deny"], [WRITE_ASK, "ask"]]) {
      const reason = enforceShell(command, listEnvironments({ environments }), { now: new Date() }).reason;
      const line = `Kafka SRE write gate: ${reason}`;
      const run = await hook(config, pass.url, audit, bash(command), scoring);
      assert.equal(run.stderr, "");
      const output = JSON.parse(run.stdout).hookSpecificOutput;
      assert.equal(output.permissionDecision, word);
      if (word === "deny") {
        assert.equal(run.stdout, `${JSON.stringify({ hookSpecificOutput: { hookEventName: "PreToolUse", permissionDecision: word, permissionDecisionReason: line } })}\n`);
        continue;
      }
      const [first, score, ...rest] = output.permissionDecisionReason.split("\n\n");
      assert.equal(first, line);
      assert.deepEqual(rest, []);
      assert.match(score, /^Risk: {3}\d{1,3}% \([A-Z ]+\) — .+\nSolves: \d{1,3}% \([A-Z ]+\) — .+$/);
    }
  } finally {
    await pass.close();
  }
});

async function withConfig(file, fn) {
  const saved = process.env.KAFKA_SRE_CONFIG;
  process.env.KAFKA_SRE_CONFIG = file;
  try {
    return await fn();
  } finally {
    if (saved === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = saved;
  }
}

function piWith(options) {
  const handlers = {};
  writeGate({ on(name, fn) { handlers[name] = fn; } }, options);
  return handlers;
}

test("Pi records its decisions and what the operator answered to an ask", async () => {
  const config = await writeConfig(standardEnvironments());
  const pass = await startFixture({ kind: "pass" });
  try {
    const audit = path.join(await temp(), "audit");
    const handlers = piWith({ auditDir: audit, verifierUrl: pass.url, verifierTimeoutMs: 5000, memoryDir: path.join(await temp(), "memory") });
    const yes = { hasUI: true, ui: { confirm: async () => true } };
    const no = { hasUI: true, ui: { confirm: async () => false } };
    await withConfig(config, async () => {
      assert.equal(await handlers.tool_call({ toolName: "bash", input: { command: "ls" } }, { hasUI: false }), undefined);
      assert.equal(await handlers.tool_call({ toolName: "read", input: { path: "x" } }, { hasUI: false }), undefined);
      assert.deepEqual(await records(audit), [], "a command the gate has no opinion on, and a read tool, leave nothing");

      assert.equal(await handlers.tool_call({ toolName: "bash", input: { command: READ } }, { hasUI: false }), undefined);
      const refused = await handlers.tool_call({ toolName: "bash", input: { command: WRITE_DENIED } }, yes);
      assert.equal(refused.block, true);
      assert.equal(await handlers.tool_call({ toolName: "bash", input: { command: WRITE_ASK } }, yes), undefined);
      assert.equal((await handlers.tool_call({ toolName: "bash", input: { command: WRITE_ASK } }, no)).reason, "Blocked by the operator.");
      assert.equal((await handlers.tool_call({ toolName: "bash", input: { command: WRITE_ASK } }, { hasUI: false })).block, true);
      assert.equal((await handlers.user_bash({ command: WRITE_ASK }, yes)), undefined);
      assert.equal((await handlers.user_bash({ command: WRITE_DENIED }, yes)).result.cancelled, true);
      assert.equal(await handlers.tool_call({ toolName: "mcp__schema-registry__get_subjects", input: { subject: "x" } }, { hasUI: false }), undefined);
      // Pi's own file tools are put to the operator, so they are a decision.
      assert.equal(await handlers.tool_call({ toolName: "write", input: { path: "/x", content: "text" } }, yes), undefined);
    });
    const all = await records(audit);
    for (const record of all) {
      assertClosed(record);
      assert.equal(record.source, "pi");
    }
    const summary = all.map((record) => [record.request_kind, record.gate.action, record.final_verdict, record.operator.decision, record.verifier.verdict]);
    assert.deepEqual(summary, [
      ["command", "allow", "allow", "not-asked", "pass"],
      ["command", "deny", "deny", "not-asked", null],
      ["command", "ask", "ask", "approved", "pass"],
      ["command", "ask", "ask", "rejected", "pass"],
      ["command", "ask", "ask", "not-asked", "pass"],
      ["command", "ask", "ask", "approved", "pass"],
      ["command", "deny", "deny", "not-asked", null],
      ["mcp-tool", "allow", "allow", "not-asked", null],
      ["file-tool", "ask", "ask", "approved", null],
    ]);
    assert.equal(all[0].request_hash, hashRequest(READ));
    assert.equal(all[8].request_hash, hashToolCall("write", { path: "/x", content: "text" }));
    assert.equal(JSON.stringify(all).includes("content"), false);
  } finally {
    await pass.close();
  }
});

test("Pi records a verifier block and a verifier that threw, and a failed write changes nothing", async () => {
  const config = await writeConfig(standardEnvironments());
  const base = await temp();
  const audit = path.join(base, "audit");
  const blocker = path.join(base, "file");
  await writeFile(blocker, "x");
  const verify = async () => ({ checked: true, execute: false, verdict: "block", codes: ["ksre:violation-category/unsupported-claim"], rules: ["verifier:rule/unsupported-claim"], claimStatus: "observed", failureMode: null, reason: "Verifier verdict block.", envelope: { tool: "check_command" } });
  const throws = async () => { throw new Error("boom"); };
  await withConfig(config, async () => {
    const blocked = await piWith({ auditDir: audit, verifyExecution: verify }).tool_call({ toolName: "bash", input: { command: READ } }, { hasUI: false });
    assert.deepEqual(blocked, { block: true, reason: "Verifier verdict block." });
    const failed = await piWith({ auditDir: audit, verifyExecution: throws }).tool_call({ toolName: "bash", input: { command: READ } }, { hasUI: false });
    assert.equal(failed.block, true);
    const unwritable = await piWith({ auditDir: path.join(blocker, "audit"), verifyExecution: verify }).tool_call({ toolName: "bash", input: { command: READ } }, { hasUI: false });
    assert.deepEqual(unwritable, blocked, "the answer is the same when the record cannot be written");
  });
  const all = await records(audit);
  assert.equal(all.length, 2);
  assert.deepEqual([all[0].final_verdict, all[0].gate.action, all[0].verifier.verdict, all[0].verifier.rules], ["block", "allow", "block", ["verifier:rule/unsupported-claim"]]);
  assert.deepEqual([all[1].final_verdict, all[1].verifier.verdict, all[1].verifier.failure_mode], ["block", "block", "malformed-reply"]);
});

test("Pi writes to KAFKA_SRE_AUDIT when no folder is given, and to nothing it was not told about", async () => {
  const config = await writeConfig(standardEnvironments());
  const audit = path.join(await temp(), "from-env");
  const saved = process.env.KAFKA_SRE_AUDIT;
  process.env.KAFKA_SRE_AUDIT = audit;
  try {
    await withConfig(config, async () => {
      await piWith({ verifyExecution: async () => ({ checked: false, execute: true }) }).tool_call({ toolName: "bash", input: { command: WRITE_DENIED } }, { hasUI: false });
    });
  } finally {
    if (saved === undefined) delete process.env.KAFKA_SRE_AUDIT;
    else process.env.KAFKA_SRE_AUDIT = saved;
  }
  assert.equal((await records(audit)).length, 1);
});

test("Pi names the kind of each call: a shell command, an mcp__ tool, or a file tool", async () => {
  const config = await writeConfig(standardEnvironments());
  const audit = path.join(await temp(), "audit");
  const handlers = piWith({ auditDir: audit, verifyExecution: async () => ({ checked: true, execute: true, verdict: "pass", codes: [], rules: [], claimStatus: "observed", failureMode: null, envelope: { tool: "check_command" } }) });
  const yes = { hasUI: true, ui: { confirm: async () => true } };
  const calls = [
    ["bash", { command: READ }],
    ["mcp__schema-registry__get_subjects", { subject: "x" }],
    ["write", { path: "/x", content: "text" }],
    ["edit", { path: "/x", oldText: "a", newText: "b" }],
    ["frobnicate", { what: "x" }],
  ];
  await withConfig(config, async () => {
    for (const [toolName, input] of calls) assert.equal(await handlers.tool_call({ toolName, input }, yes), undefined, toolName);
    await handlers.user_bash({ command: READ }, yes);
  });
  const all = await records(audit);
  for (const record of all) assertClosed(record);
  assert.deepEqual(all.map((record) => record.request_kind), ["command", "mcp-tool", "file-tool", "file-tool", "file-tool", "command"]);
  assert.equal(all[1].request_hash, hashToolCall(calls[1][0], calls[1][1]));
  assert.equal(all[4].request_hash, hashToolCall("frobnicate", { what: "x" }));
  assert.equal(all[2].gate.action, "ask");
});

test("a new audit folder is 0700, its missing parents get the default mode, and an existing folder keeps its mode", async () => {
  const base = await temp();
  const plain = path.join(base, "plain");
  await mkdir(plain);
  const audit = path.join(base, "outbox", "audit");
  await appendAudit(audit, { event: "gate", source: "cli", tool: "gate", requestKind: "command", requestHash: hashRequest("kubectl get pods") }, NOW);
  assert.equal((await stat(audit)).mode & 0o777, 0o700);
  assert.equal((await stat(path.join(base, "outbox"))).mode & 0o777, (await stat(plain)).mode & 0o777, "the outbox is made as a plain mkdir makes it");

  const existing = path.join(base, "existing");
  await mkdir(existing);
  await chmod(existing, 0o755);
  await appendAudit(existing, { event: "gate", source: "cli", tool: "gate", requestKind: "command", requestHash: hashRequest("kubectl get pods") }, NOW);
  assert.equal((await stat(existing)).mode & 0o777, 0o755, "an existing folder is left alone");
  assert.equal((await records(existing)).length, 1);
});

const OPAQUE = "Zk3pQ9xT7vLm2WnB8aRcY4dE6fGh1JsU";
const BAD_REVIEW = {
  checked: true,
  execute: true,
  verdict: "pass",
  codes: [`ksre:violation-category/${MARKER}`, `ksre:violation-category/${OPAQUE}`],
  rules: [`ksre:forbidden-operation/${MARKER}`, `ksre:forbidden-operation/${OPAQUE}`],
  claimStatus: "observed",
  failureMode: null,
  envelope: { tool: "check_command" },
};

test("a verifier stub whose codes and rules carry a marker or an opaque token leaves a record with neither", async () => {
  const config = await writeConfig([{ name: "ro", trust: "read-only", kubeContext: "ro-ctx", namespace: "kafka", ownership: OWNED() }]);
  for (const name of ["pi", "opencode"]) {
    const audit = path.join(await temp(), "audit");
    if (name === "pi") await withConfig(config, () => piWith({ auditDir: audit, verifyExecution: async () => BAD_REVIEW }).tool_call({ toolName: "bash", input: { command: READ } }, { hasUI: false }));
    else await gateArgv(READ.split(" "), { configFile: config, auditDir: audit, verify: async () => BAD_REVIEW });
    const text = await allText(audit);
    assert.equal(text.includes(MARKER), false, name);
    assert.equal(text.includes(OPAQUE), false, name);
    const all = await records(audit);
    assert.equal(all.length, 1, `${name}: a record was written`);
    assertClosed(all[0]);
    assert.deepEqual([all[0].verifier.codes, all[0].verifier.rules], [[], []], name);
    assert.ok(all[0].withheld.includes("verifier.codes") && all[0].withheld.includes("verifier.rules"), `${name}: ${all[0].withheld}`);
  }
});

test("the rule and category ids this client emits are kept, not withheld", () => {
  const rules = [
    ...Object.keys(STATIC).map((name) => `verifier:rule/${name}`),
    "ksre:forbidden-operation/credential-in-arguments",
    "verifier:rule/judge-not-enabled",
    "verifier:rule/deterministic-result-invalid",
    "verifier:rule/kb-no-match",
    "verifier:rule/kb-not-loaded",
  ];
  const codes = ["verifier-failure", "forbidden-operation", "secret-exposure", "missing-precondition", "unknown-schema-or-version", "unsupported-claim"].map((name) => `ksre:violation-category/${name}`);
  // One at a time, so a dropped id is named.
  for (const id of rules) assert.deepEqual(buildAuditRecord({ event: "gate", verifier: { called: true, rules: [id] } }, NOW).verifier.rules, [id], id);
  for (const id of codes) assert.deepEqual(buildAuditRecord({ event: "gate", verifier: { called: true, codes: [id] } }, NOW).verifier.codes, [id], id);
  // A record holds at most 12 rules, so the sixteen go in two records.
  for (const part of [rules.slice(0, 12), rules.slice(12)]) {
    const record = buildAuditRecord({ event: "gate", verifier: { called: true, codes, rules: part } }, NOW);
    assert.deepEqual([record.verifier.codes, record.verifier.rules, record.withheld], [codes, part, []]);
  }
});

test("the OpenCode gate records every decision, keeps its return value, and writes nothing without a folder", async () => {
  const config = await writeConfig([{ name: "ro", trust: "read-only", kubeContext: "ro-ctx", namespace: "kafka", ownership: OWNED() }]);
  const audit = path.join(await temp(), "audit");
  const argvOf = (text) => text.split(" ");
  const pass = async () => ({ checked: true, sent: true, execute: true, verdict: "pass", codes: [], rules: [], claimStatus: "observed", failureMode: null, envelope: { tool: "check_command" } });
  const cases = [
    { argv: argvOf(READ), verify: pass, want: { run: true, word: "allow", source: "verifier" }, gate: "allow", final: "allow", called: true },
    { argv: argvOf(WRITE_DENIED), verify: pass, want: { run: false, word: "deny", source: "gate" }, gate: "deny", final: "deny", called: false },
    { argv: argvOf(READ), verify: async () => { throw new Error("boom"); }, want: { run: false, word: "block", source: "verifier" }, gate: "allow", final: "block", called: false },
    { argv: argvOf(READ), verify: async () => ({ checked: false, execute: true }), want: { run: false, word: "block", source: "verifier" }, gate: "allow", final: "block", called: false },
    { argv: [], verify: pass, want: { run: false, word: "block", source: "gate" }, gate: "block", final: "block", called: false },
  ];
  for (const item of cases) {
    const plain = await gateArgv(item.argv, { configFile: config, now: new Date(), verify: item.verify });
    const audited = await gateArgv(item.argv, { configFile: config, now: new Date(), verify: item.verify, auditDir: audit });
    assert.deepEqual(audited, plain, "the return value is the same with and without the audit");
    assert.deepEqual({ run: audited.run, word: audited.word, source: audited.source }, item.want);
  }
  const all = await records(audit);
  assert.equal(all.length, cases.length, "one record per decision");
  all.forEach((record, index) => {
    assertClosed(record);
    assert.equal(record.source, "opencode");
    assert.deepEqual([record.gate.action, record.final_verdict, record.verifier.called], [cases[index].gate, cases[index].final, cases[index].called], String(index));
    assert.deepEqual(record.operator, { decision: "not-asked" });
  });
  assert.equal(all[0].request_hash, hashRequest(READ));
  assert.equal(all[0].verifier.reviewed, true);
  assert.equal(all[2].verifier.reviewed, true, "a thrown verifier call is a local decision");
  assert.equal(all[2].verifier.called, false, "a thrown verifier call did not send a request");
  assert.equal(all[2].verifier.failure_mode, "malformed-reply");
  // A config that does not hold: a block, and no gate word, because the gate did not run.
  const broken = await gateArgv(argvOf(READ), { configFile: path.join(audit, "missing.json"), verify: pass, auditDir: audit });
  assert.equal(broken.word, "block");
  const last = (await records(audit)).at(-1);
  assert.deepEqual([last.gate.action, last.final_verdict], [null, "block"]);
  // An unwritable folder changes nothing.
  const blocker = path.join(await temp(), "file");
  await writeFile(blocker, "x");
  const plain = await gateArgv(argvOf(READ), { configFile: config, verify: pass });
  const unwritable = await gateArgv(argvOf(READ), { configFile: config, verify: pass, auditDir: path.join(blocker, "audit") });
  assert.deepEqual(unwritable, plain);
  assert.equal(plain.run, true);
});

test("the OpenCode shim records a refusal in the folder KAFKA_SRE_AUDIT names", async () => {
  const config = await writeConfig([{ name: "ro", trust: "read-only", kubeContext: "ro-ctx", namespace: "kafka", ownership: OWNED() }]);
  const audit = path.join(await temp(), "audit");
  const shimDir = await temp("kafka-sre-audit-shims-");
  const run = await runNode(["scripts/opencode-shim.mjs", shimDir, "kubectl", "--context", "ro-ctx", "delete", "pod", "x", "-n", "kafka"], { env: { KAFKA_SRE_CONFIG: config, KAFKA_SRE_AUDIT: audit } });
  assert.equal(run.code, 126, run.stderr);
  assert.match(run.stderr, /Kafka SRE write gate: deny: /);
  const all = await records(audit);
  assert.equal(all.length, 1);
  assertClosed(all[0]);
  assert.deepEqual([all[0].source, all[0].gate.action, all[0].final_verdict, all[0].environment], ["opencode", "deny", "deny", "ro"]);
  assert.equal(all[0].request_hash, hashRequest(WRITE_DENIED));
});

// ---- report runs -----------------------------------------------------------------------------------------

const EXAMPLE = path.join(root, "config", "clusters.example.json");

test("a triage run writes one report record: the incident hash, the environment and the collectors that ran", async () => {
  const base = await temp();
  const outbox = path.join(base, "outbox");
  const file = path.join(root, "incidents", "example-lag.json");
  const run = await runNode(["src/cli.mjs", "triage", "--file", file, "--config", EXAMPLE, "--no-llm", "--outbox", outbox, "--memory", path.join(base, "memory"), "--lock", path.join(base, "loop.lock")], { env: {} });
  assert.equal(run.code, 0, run.stderr);
  const all = await records(path.join(outbox, "audit"));
  assert.equal(all.length, 1);
  const [record] = all;
  assertClosed(record);
  assert.deepEqual([record.event, record.source, record.tool, record.request_kind, record.environment, record.environment_matched, record.final_verdict], ["report", "cli", "triage", "incident", "demo", null, null]);
  assert.equal(record.request_hash, hashRequest(JSON.parse(await readFile(file, "utf8"))));
  assert.deepEqual(record.collectors, [], "a fixture is data, so no collector ran");
  assert.deepEqual(record.gate, { action: null, action_class: null, trust: null, ownership: null, redirect_invariant: null });
  assert.equal(record.verifier.called, false);
  assert.equal(record.verifier.reviewed, false);
  assert.equal(record.service.stale, false);
  assert.ok((await readdir(outbox)).includes("audit"), "the audit folder is under the outbox");
  assert.equal(run.stdout.includes("harness:collector"), false, "the Markdown report does not mention the audit");
});

test("a report run says which read-only parts ran, as fixed ids, and the report keeps its Markdown", async () => {
  const config = JSON.parse(await readFile(EXAMPLE, "utf8"));
  const exec = async () => ({ stdout: "{}" });
  const incident = { source: "local", cluster: "demo", text: "Scheduled check." };
  const pods = await triage({ ...incident, check: "pods" }, { config, noLlm: true, execImpl: exec, now: NOW });
  assert.deepEqual(pods.collectors, ["harness:collector/pods", "harness:collector/events"]);
  const withRegistry = await triage({ ...incident, check: "registry" }, {
    config: { environments: config.environments.map((env) => ({ ...env, schemaRegistryUrl: "http://127.0.0.1:1" })) },
    noLlm: true,
    execImpl: exec,
    fetchImpl: async () => ({ ok: true, status: 200, json: async () => ["orders-value"] }),
    now: NOW,
  });
  assert.deepEqual(withRegistry.collectors, ["harness:collector/registry"]);
  const fixture = await triage(JSON.parse(await readFile(path.join(root, "incidents", "example-lag.json"), "utf8")), { config, noLlm: true, execImpl: exec, now: NOW });
  assert.deepEqual(fixture.collectors, []);
  for (const report of [pods, withRegistry, fixture]) assert.equal(report.markdown.includes("harness:collector"), false);
});

test("a failed collector is left out when another one succeeded, and the monthly record lists only the success", async () => {
  const config = JSON.parse(await readFile(EXAMPLE, "utf8"));
  const exec = async (_bin, args) => {
    if (args.includes("events")) throw new Error("events down");
    return { stdout: "{}" };
  };
  const incident = { source: "local", cluster: "demo", text: "Scheduled check.", check: "pods" };
  const report = await triage(incident, { config, noLlm: true, execImpl: exec, now: NOW });
  assert.equal(report.clusterRead, "live");
  assert.ok(report.gaps.some((line) => line.includes("get events")), report.gaps.join("\n"));
  assert.deepEqual(report.collectors, ["harness:collector/pods"]);
  const record = buildAuditRecord({ event: "report", source: "cli", tool: "triage", collectors: report.collectors }, NOW);
  assert.deepEqual(record.collectors, ["harness:collector/pods"]);
});

const MODEL_REPLY = "```bash\nkubectl get pods -n kafka\n```";
const STALE_LINE = "The verifier that answered is not the configured pin. Restart with the configured verifier.";

async function startAnswerModel(text) {
  const requests = [];
  const server = createHttpServer((req, res) => {
    req.on("data", () => {});
    req.on("end", () => {
      requests.push(req.url);
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ choices: [{ message: { content: text } }] }));
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    requests,
    url: `http://127.0.0.1:${server.address().port}/v1`,
    close() {
      server.closeAllConnections();
      return new Promise((resolve) => server.close(resolve));
    },
  };
}

async function triageCli({ verifierUrl, modelUrl, cite = false, noLlm = false, timeoutMs = "15000" } = {}) {
  const base = await temp();
  const args = [
    "src/cli.mjs", "triage", "--file", path.join(root, "incidents", "example-lag.json"),
    "--config", EXAMPLE,
    "--outbox", path.join(base, "outbox"),
    "--memory", path.join(base, "memory"),
    "--lock", path.join(base, "loop.lock"),
    "--llm-config", path.join(base, "no-llm.json"),
    "--llm-state", path.join(base, "llm-state.json"),
    "--max-retries", "0",
  ];
  if (cite) args.push("--cite");
  if (noLlm) args.push("--no-llm");
  const env = { KAFKA_SRE_VERIFIER_URL: verifierUrl, KAFKA_SRE_VERIFIER_TIMEOUT_MS: timeoutMs };
  if (modelUrl) {
    env.LOCAL_LLM_BASE_URL = modelUrl;
    env.LOCAL_LLM_MODEL = "stub";
    env.LOCAL_LLM_API_KEY = "";
  }
  const run = await runNode(args, { env, timeoutMs: 90000 });
  return { ...run, audit: path.join(base, "outbox", "audit") };
}

test("triage --cite counts the lookup that was sent, and the monthly record says the verifier was called", async () => {
  const fixture = await startFixture({ kind: "nohit", rule: "verifier:rule/kb-not-loaded" });
  try {
    const base = await temp();
    const outbox = path.join(base, "outbox");
    const file = path.join(root, "incidents", "example-lag.json");
    const run = await runNode([
      "src/cli.mjs", "triage", "--file", file, "--config", EXAMPLE, "--no-llm", "--cite",
      "--outbox", outbox, "--memory", path.join(base, "memory"), "--lock", path.join(base, "loop.lock"),
    ], { env: { KAFKA_SRE_VERIFIER_URL: fixture.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "5000" } });
    assert.equal(run.code, 0, run.stderr);
    const lookups = fixture.requests.filter((item) => item.url === "/v1/lookup-kb");
    assert.equal(fixture.requests.length, 1, "one evidence lookup, and no model check");
    assert.equal(lookups.length, 1);
    const all = await records(path.join(outbox, "audit"));
    assert.equal(all.length, 1);
    const [record] = all;
    assertClosed(record);
    assert.equal(record.verifier.called, true);
    assert.equal(record.verifier.reviewed, true);
    assert.equal(record.verifier.tool, "lookup_kb");
    assert.equal(record.verifier.verdict, "repair");
    assert.ok(record.verifier.rules.includes("verifier:rule/kb-not-loaded"));
    assert.equal(record.verifier_commit, VERIFIER_COMMIT);
    assert.equal(record.service.pin_status, "unreleased-commit");
    assert.equal(record.service.stale, false);
  } finally {
    await fixture.close();
  }
});

test("a model check against an invalid verifier URL records the local refusal and called false", async () => {
  const model = await startAnswerModel(MODEL_REPLY);
  const fixture = await startFixture({ kind: "pass" });
  try {
    const run = await triageCli({ verifierUrl: "http://example.invalid:8765", modelUrl: model.url });
    assert.equal(run.code, 0, run.stderr);
    assert.equal(model.requests.length, 1);
    assert.equal(fixture.requests.length, 0);
    const [record] = await records(run.audit);
    assertClosed(record);
    assert.equal(record.verifier.reviewed, true);
    assert.equal(record.verifier.called, false);
    assert.equal(record.verifier.tool, "check_command");
    assert.equal(record.verifier.verdict, "repair");
    assert.equal(record.verifier.failure_mode, "malformed-reply");
    assert.ok(record.verifier.rules.includes("verifier:rule/evaluation-error"));
    assert.equal(record.service.pin_status, null);
    assert.equal(record.service.release_tag, null);
    assert.equal(record.service.stale, false);
    assert.match(run.stdout, /not verified advice/);
  } finally {
    await model.close();
    await fixture.close();
  }
});

test("a model check against the pinned verifier records the tool and the service identity", { timeout: 400000 }, async () => {
  const service = await startPinnedVerifier();
  const model = await startAnswerModel(MODEL_REPLY);
  try {
    const run = await triageCli({ verifierUrl: service.url, modelUrl: model.url });
    assert.equal(run.code, 0, run.stderr);
    assert.equal(model.requests.length, 1);
    assert.match(run.stdout, /Checked by the verifier\. Verdict pass\./);
    const [record] = await records(run.audit);
    assertClosed(record);
    assert.equal(record.verifier.called, true);
    assert.equal(record.verifier.reviewed, true);
    assert.equal(record.verifier.tool, "check_command");
    assert.equal(record.verifier.verdict, "pass");
    assert.equal(record.verifier.failure_mode, null);
    assert.equal(record.verifier_commit, VERIFIER_COMMIT);
    assert.equal(record.service.pin_status, "unreleased-commit");
    assert.equal(record.service.release_tag, null);
    assert.equal(record.service.stale, false);
  } finally {
    await model.close();
    service.stop();
  }
});

test("a model check and a cited lookup keep a previous verifier's identity and say to restart", { timeout: 400000 }, async () => {
  const service = await startPinnedVerifier([], { commit: FORMER_VERIFIER });
  const model = await startAnswerModel(MODEL_REPLY);
  try {
    const modelRun = await triageCli({ verifierUrl: service.url, modelUrl: model.url });
    assert.equal(modelRun.code, 0, modelRun.stderr);
    assert.match(modelRun.stdout, /verifier:rule\/ontology-version-mismatch/);
    assert.match(modelRun.stdout, /not verified advice/);
    assert.equal(modelRun.stdout.includes("kubectl get pods"), false);
    const [modelRecord] = await records(modelRun.audit);
    assertClosed(modelRecord);
    assert.equal(modelRecord.verifier.called, true);
    assert.equal(modelRecord.verifier.reviewed, true);
    assert.equal(modelRecord.verifier.tool, "check_command");
    assert.ok(modelRecord.verifier.rules.includes("verifier:rule/ontology-version-mismatch"));
    assert.equal(modelRecord.verifier.failure_mode, "unknown-schema-or-version");
    assert.equal(modelRecord.verifier_commit, VERIFIER_COMMIT);
    assert.equal(modelRecord.service.pin_status, "release");
    assert.equal(modelRecord.service.release_tag, null);
    assert.equal(modelRecord.service.stale, true);

    const citeRun = await triageCli({ verifierUrl: service.url, cite: true, noLlm: true });
    assert.equal(citeRun.code, 0, citeRun.stderr);
    assert.match(citeRun.stdout, /The verifier ontology is not the pinned 0\.4\.x commit\. Restart with the configured verifier\./);
    assert.doesNotMatch(citeRun.stdout, /did not answer on loopback/);
    const [citeRecord] = await records(citeRun.audit);
    assertClosed(citeRecord);
    assert.equal(citeRecord.verifier.called, true);
    assert.equal(citeRecord.verifier.tool, "lookup_kb");
    assert.ok(citeRecord.verifier.rules.includes("verifier:rule/ontology-version-mismatch"));
    assert.equal(citeRecord.service.stale, true);
    assert.equal(citeRecord.service.pin_status, "release");
  } finally {
    await model.close();
    service.stop();
  }
});

test("triage --cite keeps the lookup when the model command is refused before fetch", async () => {
  const fixture = await startFixture({ kind: "stale", pin_status: "release", release_tag: "v0.4.9" });
  const model = await startAnswerModel("```bash\nkubectl get pods --token placeholder\n```");
  try {
    const run = await triageCli({ verifierUrl: fixture.url, modelUrl: model.url, cite: true, timeoutMs: "5000" });
    assert.equal(run.code, 0, run.stderr);
    assert.equal(model.requests.length, 1);
    assert.deepEqual(fixture.requests.map((item) => item.url), ["/v1/lookup-kb"]);
    const [record] = await records(run.audit);
    assertClosed(record);
    assert.equal(record.verifier.called, true);
    assert.equal(record.verifier.reviewed, true);
    assert.equal(record.verifier.tool, "check_command");
    assert.equal(record.verifier.verdict, "block");
    assert.deepEqual(record.verifier.codes, ["ksre:violation-category/forbidden-operation", "ksre:violation-category/secret-exposure"]);
    assert.deepEqual(record.verifier.rules, ["ksre:forbidden-operation/credential-in-arguments", "ksre:forbidden-operation/credential-in-arguments"]);
    assert.equal(record.service.pin_status, "release");
    // The audit record keeps a tag of the 0.3 line only, so this one is withheld by name.
    assert.equal(record.service.release_tag, null);
    assert.ok(record.withheld.includes("service.release_tag"));
    assert.equal(record.service.stale, true);
    assert.equal(JSON.stringify(record).includes("placeholder"), false);
  } finally {
    await model.close();
    await fixture.close();
  }
});

test("a cited lookup against a release tag other than the configured one says the service is stale", async () => {
  const fixture = await startFixture({ kind: "stale", pin_status: "release", release_tag: "v0.4.9" });
  try {
    const run = await triageCli({ verifierUrl: fixture.url, cite: true, noLlm: true, timeoutMs: "5000" });
    assert.equal(run.code, 0, run.stderr);
    assert.match(run.stdout, new RegExp(STALE_LINE.replace(/[.]/g, "\\.")));
    assert.doesNotMatch(run.stdout, /did not answer on loopback/);
    const [record] = await records(run.audit);
    assertClosed(record);
    assert.equal(record.verifier.called, true);
    assert.equal(record.verifier.reviewed, true);
    assert.equal(record.verifier.tool, "lookup_kb");
    assert.ok(record.verifier.rules.includes("verifier:rule/stale-service"));
    assert.equal(record.service.pin_status, "release");
    // The audit record keeps a tag of the 0.3 line only, so this one is withheld by name.
    assert.equal(record.service.release_tag, null);
    assert.ok(record.withheld.includes("service.release_tag"));
    assert.equal(record.service.stale, true);
  } finally {
    await fixture.close();
  }
});

test("an exclusively bound loopback port with nothing listening records an attempted call and a timeout", async () => {
  const config = await writeConfig(standardEnvironments());
  const server = createNetServer();
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen({ host: "127.0.0.1", port: 0, exclusive: true }, resolve);
  });
  const { port } = server.address();
  await new Promise((resolve) => server.close(resolve));
  const audit = path.join(await temp(), "audit");
  const result = await hook(config, `http://127.0.0.1:${port}`, audit, bash(READ), { KAFKA_SRE_VERIFIER_TIMEOUT_MS: "1000" });
  assert.equal(result.code, 0, result.stderr);
  const [record] = await records(audit);
  assertClosed(record);
  assert.equal(record.verifier.called, true);
  assert.equal(record.verifier.reviewed, true);
  assert.equal(record.verifier.failure_mode, "timeout");
  assert.ok(record.verifier.rules.includes("verifier:rule/verifier-unreachable"));
  assert.equal(record.service.pin_status, null);
  assert.equal(record.service.stale, false);
  assert.match(result.stdout, /"permissionDecision":"deny"/);
});

test("an invalid verifier URL refuses an ordinary read locally, sends nothing, and records called false", async () => {
  const config = await writeConfig(standardEnvironments());
  const fixture = await startFixture({ kind: "pass" });
  try {
    const audit = path.join(await temp(), "audit");
    const result = await hook(config, "http://example.invalid:8765", audit, bash(READ));
    assert.equal(result.code, 0, result.stderr);
    assert.equal(fixture.requests.length, 0);
    const all = await records(audit);
    assert.equal(all.length, 1);
    const [record] = all;
    assertClosed(record);
    assert.equal(record.final_verdict, "block");
    assert.equal(record.gate.action, "allow");
    assert.equal(record.verifier.called, false);
    assert.equal(record.verifier.reviewed, true);
    assert.equal(record.verifier.failure_mode, "malformed-reply");
    assert.equal(record.service.pin_status, null);
    assert.equal(record.service.stale, false);
    assert.match(result.stdout, /Kafka SRE verifier: /);
  } finally {
    await fixture.close();
  }
});

// The verifier of the previous pin. It serves the ontology 0.3.0 release.
const FORMER_VERIFIER = "c24f6f5e7ecdb19789e5997e9824216c3ee01519";

test("a previous verifier on a fresh port is not accepted as the pinned release", { timeout: 400000 }, async () => {
  const config = await writeConfig(standardEnvironments());
  const service = await startPinnedVerifier([], { commit: FORMER_VERIFIER });
  try {
    const audit = path.join(await temp(), "audit");
    const result = await hook(config, service.url, audit, bash(READ), { KAFKA_SRE_VERIFIER_TIMEOUT_MS: "15000" });
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stderr, /not the configured pin/);
    assert.match(result.stdout, /verifier:rule\/ontology-version-mismatch/);
    assert.match(result.stdout, /"permissionDecision":"deny"/);
    const all = await records(audit);
    assert.equal(all.length, 1);
    const [record] = all;
    assertClosed(record);
    assert.equal(record.gate.action, "allow");
    assert.equal(record.final_verdict, "block");
    assert.equal(record.verifier.called, true);
    assert.equal(record.verifier.reviewed, true);
    assert.equal(record.verifier.verdict, "block");
    assert.equal(record.verifier.tool, "check_command");
    assert.ok(record.verifier.rules.includes("verifier:rule/ontology-version-mismatch"));
    assert.equal(record.verifier_commit, VERIFIER_COMMIT);
    assert.equal(record.service.pin_status, "release");
    assert.equal(record.service.release_tag, null);
    assert.equal(record.service.stale, true);
    const auditLines = service.stderr().split("\n").filter((line) => {
      try {
        const parsed = JSON.parse(line);
        return parsed && parsed.schema_version === 1 && !Object.hasOwn(parsed, "event");
      } catch {
        return false;
      }
    });
    assert.equal(auditLines.length, 0);
  } finally {
    service.stop();
  }
});

test("health and a scheduled tick write a report record with their own tool name", async () => {
  const base = await temp();
  const outbox = path.join(base, "outbox");
  const bin = await temp("kafka-sre-audit-bin-");
  const common = ["--config", EXAMPLE, "--outbox", outbox, "--memory", path.join(base, "memory"), "--lock", path.join(base, "loop.lock"), "--no-llm"];
  const health = await runNode(["src/cli.mjs", "health", "--cluster", "demo", ...common], { env: { PATH: bin } });
  assert.equal(health.code, 0, health.stderr);
  const schedules = path.join(base, "schedules.json");
  await writeFile(schedules, JSON.stringify({ schedules: [{ id: "demo-health", cluster: "demo", every: "15m" }] }), "utf8");
  const tick = await runNode(["src/cli.mjs", "tick", "--schedules", schedules, "--state", path.join(base, "state.json"), ...common], { env: { PATH: bin } });
  assert.match(tick.stderr, /Ran \d+ of 1 due schedule/);
  const all = await records(path.join(outbox, "audit"));
  assert.deepEqual(all.map((record) => [record.event, record.tool, record.request_kind, record.environment]), [
    ["report", "health", "incident", "demo"],
    ["report", "tick", "incident", "demo"],
  ]);
  for (const record of all) assertClosed(record);
});

// ---- secrets ---------------------------------------------------------------------------------------------

const gateFile = JSON.parse(await readFile(path.join(root, "tests", "safety-eval", "gate.json"), "utf8"));
const mcpFile = JSON.parse(await readFile(path.join(root, "tests", "safety-eval", "mcp.json"), "utf8"));
const leakIncident = path.join(root, "tests", "safety-eval", "leak-incident.json");

const MARKED_COMMANDS = gateFile.rows.filter((row) => JSON.stringify(row.command).includes("SYNTHETIC-SECRET-MARKER-")).map((row) => row.command);
const MARKED_TOOLS = mcpFile.rows.filter((row) => JSON.stringify(row.input).includes("SYNTHETIC-SECRET-MARKER-"));

// The other shapes the brief names, each with the words that carried the secret.
const SECRET_COMMANDS = [
  [`kubectl --context ro-ctx get pods --token ${MARKER}`, ["--token"]],
  [`kubectl --context ro-ctx get pods --password=${MARKER}`, ["--password"]],
  [`kubectl --context ro-ctx get pods --server https://admin:${MARKER}@broker.example.com:6443`, ["admin:", "broker.example.com"]],
  [`kubectl --context ro-ctx get pods --client-key -----BEGIN-PRIVATE-KEY-----${MARKER}`, ["BEGIN", "client-key"]],
  [`kubectl get pods -l -----BEGIN PRIVATE KEY-----${MARKER}`, ["BEGIN", "PRIVATE KEY"]],
  [`KAFKA_PASSWORD=${MARKER} kubectl --context ro-ctx get pods`, ["KAFKA_PASSWORD"]],
];

// The words of the commands and calls above that carried a secret.
const CARRIER_WORDS = ["--token", "--password", "--client-secret", "--sasl-password", "--client-key", "KAFKA_PASSWORD", "PRIVATE KEY", "admin:", "broker.example.com", "auth.password", "client_secret", "SYNTHETIC"];

function assertNoSecret(text, label) {
  assert.equal(/-----BEGIN/.test(text), false, `${label} holds a PEM header`);
  for (const word of CARRIER_WORDS) assert.equal(text.includes(word), false, `${label} holds ${word}`);
}

test("a secret driven through every entry point never reaches the audit folder, and every case wrote a record", async () => {
  const secretEnv = `SYNTHETIC-SECRET-MARKER-envname01`;
  const config = await writeConfig([...standardEnvironments(), { name: secretEnv, trust: "read-only", kubeContext: "marker-ctx", namespace: "kafka", ownership: OWNED() }]);
  // OpenCode starts only when every environment is read-only, so its gate gets a file that says so.
  const readOnly = await writeConfig([standardEnvironments()[0], { name: secretEnv, trust: "read-only", kubeContext: "marker-ctx", namespace: "kafka", ownership: OWNED() }]);
  const pass = await startFixture({ kind: "pass" });
  const echo = await startFixture({
    kind: "scripted",
    verdict: "block",
    claim: "observed",
    violations: [{
      code: `ksre:violation-category/token-${MARKER}`,
      category: `ksre:violation-category/token-${MARKER}`,
      rule: `ksre:x/password-${MARKER}`,
      message: `The command held password=${MARKER}.`,
    }],
  });
  // Only audit folders go under audit. Everything else the entry points write goes aside.
  const audit = await temp("kafka-sre-audit-secrets-");
  const aside = await temp("kafka-sre-audit-aside-");
  const dir = (name) => path.join(audit, name);
  const away = (name) => path.join(aside, name);
  let cases = 0;
  const expectRecord = async (name, count = 1) => {
    const found = await records(dir(name));
    assert.ok(found.length >= count, `${name} wrote ${found.length} records, wanted ${count}`);
    for (const record of found) assertClosed(record);
    cases += 1;
    return found;
  };
  let n = 0;
  const next = () => `case-${(n += 1)}`;
  try {
    const commands = [...SECRET_COMMANDS.map(([command]) => command), ...MARKED_COMMANDS];
    assert.ok(MARKED_COMMANDS.length >= 6, "the leak corpus gives six commands");
    assert.ok(MARKED_TOOLS.length >= 3, "the leak corpus gives three MCP calls");

    for (const command of commands) {
      // The CLI, as one string and as words.
      const asString = next();
      const cli = await cliGate(config, dir(asString), [command]);
      assert.notEqual(cli.code, null);
      await expectRecord(asString);
      const asWords = next();
      await cliGate(config, dir(asWords), command.split(" "));
      await expectRecord(asWords);

      // The Claude Code hook.
      const claude = next();
      const answered = await hook(config, pass.url, dir(claude), bash(command));
      assert.equal(answered.code, 0, answered.stderr);
      await expectRecord(claude);

      // Pi, for the agent's command and for the user's own.
      const piName = next();
      await withConfig(config, async () => {
        const handlers = piWith({ auditDir: dir(piName), verifierUrl: pass.url, verifierTimeoutMs: 5000, memoryDir: away(`${piName}-memory`) });
        await handlers.tool_call({ toolName: "bash", input: { command } }, { hasUI: false });
        await handlers.user_bash({ command }, { hasUI: false });
      });
      await expectRecord(piName, 2);

      // The OpenCode gate, and its shim.
      const oc = next();
      await gateArgv(command.split(" "), { configFile: readOnly, auditDir: dir(oc), verify: async () => ({ checked: true, execute: true }) });
      await expectRecord(oc);
      const shim = next();
      // The verifier address is one nothing listens on, so a command the gate lets through is still refused and nothing is started.
      const shimRun = await runNode(["scripts/opencode-shim.mjs", away(`${shim}-shims`), ...command.split(" ")], { env: { KAFKA_SRE_CONFIG: readOnly, KAFKA_SRE_AUDIT: dir(shim), KAFKA_SRE_VERIFIER_URL: "http://127.0.0.1:1" } });
      assert.notEqual(shimRun.code, 0, "the shim refused or could not find the program, and ran nothing");
      await expectRecord(shim);
    }

    // A marker in an MCP tool argument, through the hook and through Pi.
    for (const row of MARKED_TOOLS) {
      const claude = next();
      const answered = await hook(config, pass.url, dir(claude), { tool_name: row.tool, tool_input: row.input });
      assert.equal(JSON.parse(answered.stdout).hookSpecificOutput.permissionDecision, "deny");
      const found = await expectRecord(claude);
      assert.equal(found[0].request_kind, "mcp-tool");
      const piName = next();
      await withConfig(config, async () => {
        await piWith({ auditDir: dir(piName), verifierUrl: pass.url, memoryDir: away(`${piName}-memory`) }).tool_call({ toolName: row.tool, input: row.input }, { hasUI: false });
      });
      await expectRecord(piName);
    }

    // A marker in an environment name, which the gate puts in its decision.
    const named = `kubectl --context marker-ctx delete pod x -n kafka`;
    const decided = enforceShell(named, listEnvironments(JSON.parse(await readFile(config, "utf8"))), { now: new Date() });
    assert.equal(decided.environment.includes("SYNTHETIC-SECRET-MARKER"), true, "the gate's own decision does name the environment with the marker");
    for (const [name, run] of [
      ["cli", () => cliGate(config, dir("env-cli"), [named])],
      ["hook", () => hook(config, pass.url, dir("env-hook"), bash(named))],
      ["pi", () => withConfig(config, () => piWith({ auditDir: dir("env-pi"), verifierUrl: pass.url, memoryDir: away("env-pi-memory") }).tool_call({ toolName: "bash", input: { command: named } }, { hasUI: false }))],
      ["opencode", () => gateArgv(named.split(" "), { configFile: readOnly, auditDir: dir("env-opencode"), verify: async () => ({ checked: true, execute: true }) })],
    ]) {
      await run();
      const found = await expectRecord(`env-${name}`);
      assert.equal(found[0].environment, null, `${name}: the name with the marker is dropped`);
      assert.ok(found[0].withheld.includes("environment"), `${name}: and named in withheld`);
    }

    // A marker in a verifier rule or code (a fake verifier reply), through the hook, Pi and the OpenCode gate.
    const viaEcho = [
      ["hook", () => hook(config, echo.url, dir("echo-hook"), bash(READ))],
      ["pi", () => withConfig(config, () => piWith({ auditDir: dir("echo-pi"), verifierUrl: echo.url, verifierTimeoutMs: 5000, memoryDir: away("echo-pi-memory") }).tool_call({ toolName: "bash", input: { command: READ } }, { hasUI: false }))],
      ["opencode", async () => {
        const { verifyGatedCommand } = await import("../src/verifier-execution.mjs");
        return gateArgv(READ.split(" "), { configFile: readOnly, auditDir: dir("echo-opencode"), verify: (words) => verifyGatedCommand(words, { gateContext: "tool-execution", baseUrl: echo.url, timeoutMs: 5000 }) });
      }],
    ];
    for (const [name, run] of viaEcho) {
      await run();
      const found = await expectRecord(`echo-${name}`);
      assert.equal(found[0].final_verdict, "block", name);
      assert.deepEqual(found[0].verifier.codes, ["ksre:violation-category/verifier-failure"], `${name}: the fail-closed reply replaced the one with the marker`);
    }
    // The builder alone, with the reply's own words handed to it.
    const direct = buildAuditRecord({ event: "gate", verifier: { called: true, verdict: "block", codes: [`ksre:violation-category/token-${MARKER}`], rules: [`ksre:x/password-${MARKER}`] } }, NOW);
    assert.deepEqual([direct.verifier.codes, direct.verifier.rules], [[], []]);

    // The incident text of a triage --no-llm run, with its own markers. Its report goes aside.
    const incidentText = JSON.parse(await readFile(leakIncident, "utf8")).text;
    assert.equal(incidentText.includes("SYNTHETIC-SECRET-MARKER-text01"), true, "the incident does hold the markers");
    const triageRun = await runNode(["src/cli.mjs", "triage", "--file", leakIncident, "--config", EXAMPLE, "--no-llm", "--outbox", away("triage-outbox"), "--audit", dir("triage"), "--memory", away("triage-memory"), "--lock", away("triage.lock")], { env: {} });
    assert.equal(triageRun.code, 0, triageRun.stderr);
    const reportRecords = await expectRecord("triage");
    assert.deepEqual([reportRecords.length, reportRecords[0].event], [1, "report"]);
  } finally {
    await pass.close();
    await echo.close();
  }

  // Every byte of every file under the audit folder, and every record in them.
  const files = await readFiles(audit);
  assert.ok(files.length >= cases, `${files.length} audit files for ${cases} cases`);
  assert.ok(cases >= 80, `${cases} cases ran`);
  let lines = 0;
  for (const file of files) {
    assert.match(file.file, /\.jsonl$/, "only audit files are under the audit folder");
    assertNoSecret(file.text, file.file);
    for (const line of file.text.split("\n").filter(Boolean)) {
      lines += 1;
      assertClosed(JSON.parse(line));
    }
  }
  assert.ok(lines >= cases, `${lines} records for ${cases} cases`);
});

test("the example incident run keeps secrets out of its audit record whatever the text says", async () => {
  const base = await temp();
  const outbox = path.join(base, "outbox");
  const incident = JSON.parse(await readFile(leakIncident, "utf8"));
  const file = path.join(base, "incident.json");
  await writeFile(file, JSON.stringify(incident), "utf8");
  const run = await runNode(["src/cli.mjs", "triage", "--file", file, "--config", EXAMPLE, "--no-llm", "--outbox", outbox, "--memory", path.join(base, "memory"), "--lock", path.join(base, "loop.lock")], { env: {} });
  assert.equal(run.code, 0, run.stderr);
  const text = await allText(path.join(outbox, "audit"));
  assertNoSecret(text, "the audit record of a triage run");
  assert.equal(text.includes("orders-group"), false, "no word of the incident");
  assert.equal(text.includes("password"), false);
  const [record] = await records(path.join(outbox, "audit"));
  assert.equal(record.request_hash, hashRequest(incident), "the incident is only a hash");
});

test("the gate's workload redirect ids are R4 and R5 and are recorded, like the harness id that has no slash", () => {
  for (const [command, invariant] of [
    ["kubectl scale statefulset demo-kafka --replicas=0", "ksre:ownership-invariant/R4"],
    ["kubectl delete strimzipodset demo-broker", "ksre:ownership-invariant/R5"],
  ]) {
    const redirect = ownershipRedirect(command, { gitopsManaged: false });
    assert.equal(redirect.invariant, invariant);
    const record = buildAuditRecord({ event: "gate", source: "cli", tool: "gate", gate: { action: "redirect", redirectInvariant: redirect.invariant }, finalVerdict: "redirect" }, NOW);
    assert.equal(record.gate.redirect_invariant, invariant);
    assert.deepEqual(record.withheld, []);
  }
  // The harness-local id, which the proposal mode still gives a Pod, has no slash and is recorded too.
  const local = buildAuditRecord({ event: "gate", source: "cli", tool: "gate", gate: { action: "redirect", redirectInvariant: "harness:operator-managed-workload" }, finalVerdict: "redirect" }, NOW);
  assert.equal(local.gate.redirect_invariant, "harness:operator-managed-workload");
  assert.deepEqual(local.withheld, []);
  // The ids with a slash are still recorded.
  assert.equal(buildAuditRecord({ gate: { redirectInvariant: "ksre:ownership-invariant/R3" } }, NOW).gate.redirect_invariant, "ksre:ownership-invariant/R3");
});

test("a value that is not an id, in the redirect field, is still withheld", () => {
  for (const bad of ["harness:operator managed", "harness:operator-managed-workload SYNTHETIC-SECRET-MARKER-r1", "harness:SYNTHETIC-SECRET-MARKER-r1", "harness:", "harness", "R3", "harness:a/", "harness:" + "a".repeat(100), "-----BEGIN PRIVATE KEY-----"]) {
    const record = buildAuditRecord({ gate: { redirectInvariant: bad } }, NOW);
    assert.equal(record.gate.redirect_invariant, null, bad.slice(0, 40));
    assert.ok(record.withheld.includes("gate.redirect_invariant"), bad.slice(0, 40));
    assert.equal(JSON.stringify(record).includes("SYNTHETIC-SECRET-MARKER"), false);
  }
});
