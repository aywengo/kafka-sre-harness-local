import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { appendFile, chmod, lstat, mkdir, mkdtemp, readFile, realpath, rm, stat, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { recordNote } from "../src/dashboard.mjs";
import { escapeFtsQuery, recallMemory, reindexMemory } from "../src/memory-index.mjs";
import { archiveColdMemory } from "../src/memory-dream.mjs";
import { addAgentNote, appendNoteEvent, noteId, UNTRUSTED_MEMORY_BEGIN, UNTRUSTED_MEMORY_END } from "../src/memory.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const cli = path.join(root, "src", "cli.mjs");
const NOW = "2026-12-01T12:00:00.000Z";

function run(cwd, args) {
  return spawnSync(process.execPath, [cli, ...args], { cwd, encoding: "utf8" });
}

async function repo() {
  return mkdtemp(path.join(tmpdir(), "kafka-sre-recall-"));
}

async function writeSources(dir) {
  const memory = path.join(dir, "memory");
  await mkdir(path.join(memory, "actions", "2026-11"), { recursive: true });
  await mkdir(path.join(memory, "incidents", "2026-11"), { recursive: true });
  await mkdir(path.join(dir, "outbox", "journal", "2026-11-20", "prod"), { recursive: true });
  await writeFile(path.join(memory, "decisions.jsonl"), [
    JSON.stringify({ id: "DEC-2026-001", at: "2026-11-20T10:00:00.000Z", environment: "prod", title: "Keep min.insync.replicas", decision: "min.insync.replicas stays 2 on orders-sink.", because: "The prod fence marker." }),
    JSON.stringify({ id: "DEC-2026-002", at: "2026-11-20T11:00:00.000Z", environment: "stg", title: "Staging only", decision: "STG_ONLY_TOKEN on kafka-broker-2.", because: "Not prod marker." }),
    JSON.stringify({ id: "DEC-2026-003", at: "2026-11-20T12:00:00.000Z", environment: "", title: "Global fence", decision: "GLOBAL_ONLY_TOKEN applies everywhere.", because: "No environment marker." }),
    JSON.stringify({ id: "DEC-2026-004", at: "2026-01-01T12:00:00.000Z", environment: "prod", title: "Old decision", decision: "OLD_DECISION_TOKEN from January.", because: "Too old marker." }),
  ].join("\n") + "\n");
  await writeFile(path.join(memory, "acks.jsonl"), `${JSON.stringify({ at: "2026-11-20T10:00:00.000Z", environment: "prod", action: "ack", key: "orders-sink", reason: "ACK_TOKEN known marker" })}\n`);
  await writeFile(path.join(memory, "notes.jsonl"), `${JSON.stringify({ at: "2026-11-20T10:00:00.000Z", environment: "prod", action: "archive", id: "abc", reason: "NOTE_EVENT_TOKEN marker" })}\n`);
  await writeFile(path.join(memory, "agent.md"), "# Agent memory\n\n## 2026-11-20T10:00:00.000Z [prod]\n\nAGENT_NOTE_TOKEN about orders-sink. key:value and say hello marker.\n");
  await writeFile(path.join(memory, "actions", "2026-11", "log.jsonl"), `${JSON.stringify({ at: "2026-11-20T10:00:00.000Z", environment: "prod", kind: "health", summary: "ACTION_TOKEN checked orders-sink marker" })}\n`);
  await writeFile(path.join(memory, "incidents", "2026-11", "inc_demo.01.json"), `${JSON.stringify({ id: "inc_demo.01", at: "2026-11-20T10:00:00.000Z", environment: "prod", root_cause: "INCIDENT_TOKEN disk filled on orders-sink marker." })}\n`);
  await writeFile(path.join(dir, "outbox", "journal", "2026-11-20", "prod", "brief.md"), "JOURNAL_TOKEN prod day for orders-sink marker.\n");
  await writeFile(path.join(dir, "outbox", "journal", "2026-11-20", "brief.md"), "JOURNAL_GLOBAL_TOKEN all environments marker.\n");
  await mkdir(path.join(dir, "outbox", "journal", "2026-11-20", "all"), { recursive: true });
  await writeFile(path.join(dir, "outbox", "journal", "2026-11-20", "all", "brief.md"), "ALL_DIR_BRIEF_TOKEN must stay out of the index.\n");
  await mkdir(path.join(dir, "outbox", "journal", "2026-11-20", "prod", "extra"), { recursive: true });
  await writeFile(path.join(dir, "outbox", "journal", "2026-11-20", "prod", "extra", "brief.md"), "NESTED_BRIEF_TOKEN should stay out of the index.\n");
}

test("a missing or deleted database rebuilds, and a schema bump or corrupt file is replaced", async () => {
  const dir = await repo();
  await writeSources(dir);
  const first = await recallMemory({ repoRoot: dir, env: "prod", query: "DEC-2026-001", now: NOW });
  assert.equal(first.length, 1);
  assert.match(first[0].tag, /\[Memory, 2026-11-20, prod, decision, memory\/decisions\.jsonl\]/);
  const indexPath = path.join(dir, ".state", "memory-index.sqlite");
  await rm(indexPath);
  const rebuilt = await recallMemory({ repoRoot: dir, env: "prod", query: "min.insync.replicas", now: NOW });
  assert.equal(rebuilt.length, 1);
  assert.match(rebuilt[0].snippet, /min\.insync\.replicas/);

  const { DatabaseSync } = await import("node:sqlite");
  const db = new DatabaseSync(indexPath);
  db.prepare("UPDATE meta SET value = ? WHERE key = 'schema_version'").run("0");
  db.prepare("INSERT INTO docs(source_path, environment, record_type, at, body) VALUES (?, ?, ?, ?, ?)").run(
    "memory/phantom.jsonl", "prod", "note", "2026-11-20T10:00:00.000Z", "PHANTOM_TOKEN_ONLY_IN_DB",
  );
  db.close();
  const afterBump = await recallMemory({ repoRoot: dir, env: "prod", query: "PHANTOM_TOKEN_ONLY_IN_DB", now: NOW });
  assert.equal(afterBump.length, 0);
  const stillThere = await recallMemory({ repoRoot: dir, env: "prod", query: "DEC-2026-001", now: NOW });
  assert.equal(stillThere.length, 1);

  await writeFile(indexPath, "this is not a sqlite database");
  const afterCorrupt = await recallMemory({ repoRoot: dir, env: "prod", query: "orders-sink", now: NOW });
  assert.ok(afterCorrupt.length >= 1);
  assert.match(afterCorrupt.map((hit) => hit.snippet).join("\n"), /orders-sink/);
});

test("an incremental update leaves unchanged files unparsed and refreshes a modified file and a deleted file", async () => {
  const dir = await repo();
  const memory = path.join(dir, "memory");
  await mkdir(memory, { recursive: true });
  const decisions = path.join(memory, "decisions.jsonl");
  const acks = path.join(memory, "acks.jsonl");
  const notes = path.join(memory, "notes.jsonl");
  await writeFile(decisions, `${JSON.stringify({ at: "2026-11-20T10:00:00.000Z", environment: "prod", decision: "UNCHANGED_TOKEN stays" })}\n`);
  await writeFile(acks, `${JSON.stringify({ at: "2026-11-20T10:00:00.000Z", environment: "prod", reason: "BEFORE_EDIT_TOKEN" })}\n`);
  await writeFile(notes, `${JSON.stringify({ at: "2026-11-20T10:00:00.000Z", environment: "prod", reason: "DELETED_FILE_TOKEN" })}\n`);

  const parsed = [];
  await recallMemory({ repoRoot: dir, env: "prod", query: "UNCHANGED_TOKEN", now: NOW, onParse: (relative) => parsed.push(relative) });
  assert.ok(parsed.includes("memory/decisions.jsonl"));
  assert.ok(parsed.includes("memory/acks.jsonl"));
  assert.ok(parsed.includes("memory/notes.jsonl"));

  await writeFile(acks, `${JSON.stringify({ at: "2026-11-20T10:00:00.000Z", environment: "prod", reason: "AFTER_EDIT_TOKEN" })}\n`);
  await rm(notes);

  const again = [];
  const unchanged = await recallMemory({ repoRoot: dir, env: "prod", query: "UNCHANGED_TOKEN", now: NOW, onParse: (relative) => again.push(relative) });
  assert.deepEqual(again, ["memory/acks.jsonl"]);
  assert.match(unchanged[0].snippet, /UNCHANGED_TOKEN/);
  const edited = await recallMemory({ repoRoot: dir, env: "prod", query: "AFTER_EDIT_TOKEN", now: NOW, onParse: (relative) => again.push(`again:${relative}`) });
  assert.deepEqual(again, ["memory/acks.jsonl"]);
  assert.match(edited[0].snippet, /AFTER_EDIT_TOKEN/);
  const previous = await recallMemory({ repoRoot: dir, env: "prod", query: "BEFORE_EDIT_TOKEN", now: NOW });
  assert.equal(previous.length, 0);
  const deleted = await recallMemory({ repoRoot: dir, env: "prod", query: "DELETED_FILE_TOKEN", now: NOW });
  assert.equal(deleted.length, 0);
});

test("punctuation and kafka config keys recall with an empty stderr", async () => {
  const dir = await repo();
  await writeSources(dir);
  const exact = [
    ["prod", "min.insync.replicas", /min\.insync\.replicas/],
    ["prod", "orders-sink", /orders-sink/],
    ["stg", "kafka-broker-2", /kafka-broker-2/],
    ["prod", "DEC-2026-001", /DEC-2026-001/],
  ];
  for (const [env, query, pattern] of exact) {
    const result = run(dir, ["memory", "recall", "--env", env, query, "--unframed", "--now", NOW]);
    assert.equal(result.status, 0, `${query}\n${result.stderr}\n${result.stdout}`);
    assert.equal(result.stderr, "", query);
    assert.match(result.stdout, pattern, query);
    assert.match(result.stdout, /\[Memory, \d{4}-\d{2}-\d{2}, /, query);
  }
  for (const query of ["key:value", "say \"hello\"", "min.insync.replicas:2"]) {
    const result = run(dir, ["memory", "recall", "--env", "prod", query, "--unframed", "--now", NOW]);
    assert.equal(result.status, 0, `${query}\n${result.stderr}\n${result.stdout}`);
    assert.equal(result.stderr, "", query);
  }
  const tagged = run(dir, ["memory", "recall", "--env", "prod", "min.insync.replicas", "--unframed", "--now", NOW]);
  assert.match(tagged.stdout, /\[Memory, 2026-11-20, prod, decision, memory\/decisions\.jsonl\]/);
});

test("env prod hides stg and still returns an empty-environment row", async () => {
  const dir = await repo();
  await writeSources(dir);
  const prod = run(dir, ["memory", "recall", "--env", "prod", "marker", "--unframed", "--limit", "20", "--now", NOW]);
  assert.equal(prod.status, 0, prod.stderr);
  assert.equal(prod.stderr, "");
  assert.match(prod.stdout, /GLOBAL_ONLY_TOKEN/);
  assert.equal(prod.stdout.includes("STG_ONLY_TOKEN"), false);
  assert.match(prod.stdout, /\[Memory, 2026-11-20, global, decision, memory\/decisions\.jsonl\]/);

  const stg = run(dir, ["memory", "recall", "--env", "stg", "STG_ONLY_TOKEN", "--unframed", "--now", NOW]);
  assert.equal(stg.status, 0, stg.stderr);
  assert.match(stg.stdout, /STG_ONLY_TOKEN/);
  assert.match(stg.stdout, /\[Memory, 2026-11-20, stg, decision, memory\/decisions\.jsonl\]/);

  const all = run(dir, ["memory", "recall", "--all-envs", "--unframed", "--now", NOW, "STG_ONLY_TOKEN"]);
  assert.equal(all.status, 0, all.stderr);
  assert.match(all.stdout, /STG_ONLY_TOKEN/);

  const valued = run(dir, ["memory", "recall", "--env", "prod", "--all-envs", "nope", "marker", "--now", NOW]);
  assert.equal(valued.status, 1);
  assert.match(valued.stderr, /--all-envs takes no value/);
  const badEnv = run(dir, ["memory", "recall", "--env", "bad env", "marker", "--now", NOW]);
  assert.equal(badEnv.status, 1);
  assert.match(badEnv.stderr, /Environment was rejected/);
  const missing = run(dir, ["memory", "recall", "marker", "--now", NOW]);
  assert.equal(missing.status, 1);
  assert.match(missing.stderr, /memory recall needs --env/);
});

test("type and since filter recall, and json is unframed", async () => {
  const dir = await repo();
  await writeSources(dir);
  const decisions = run(dir, ["memory", "recall", "--env", "prod", "--type", "decision", "marker", "--unframed", "--limit", "20", "--now", NOW]);
  assert.equal(decisions.status, 0, decisions.stderr);
  assert.match(decisions.stdout, /OLD_DECISION_TOKEN/);
  assert.match(decisions.stdout, /GLOBAL_ONLY_TOKEN/);
  assert.equal(decisions.stdout.includes("ACTION_TOKEN"), false);
  assert.equal(decisions.stdout.includes("INCIDENT_TOKEN"), false);
  assert.equal(decisions.stdout.includes("JOURNAL_TOKEN"), false);
  assert.equal(decisions.stdout.includes(", action,"), false);

  const recent = run(dir, ["memory", "recall", "--env", "prod", "--type", "decision", "--since", "90d", "marker", "--unframed", "--limit", "20", "--now", NOW]);
  assert.equal(recent.status, 0, recent.stderr);
  assert.match(recent.stdout, /GLOBAL_ONLY_TOKEN/);
  assert.equal(recent.stdout.includes("OLD_DECISION_TOKEN"), false);

  const incident = run(dir, ["memory", "recall", "--env", "prod", "--type", "incident", "INCIDENT_TOKEN", "--unframed", "--now", NOW]);
  assert.match(incident.stdout, /\[Memory, 2026-11-20, prod, incident, memory\/incidents\/2026-11\/inc_demo\.01\.json\]/);
  const journal = run(dir, ["memory", "recall", "--env", "prod", "--type", "journal", "marker", "--unframed", "--now", NOW]);
  assert.match(journal.stdout, /JOURNAL_TOKEN/);
  assert.equal(journal.stdout.includes("JOURNAL_GLOBAL_TOKEN"), false);
  assert.equal(journal.stdout.includes("NESTED_BRIEF_TOKEN"), false);
  assert.match(journal.stdout, /outbox\/journal\/2026-11-20\/prod\/brief\.md/);
  const allJournal = run(dir, ["memory", "recall", "--all-envs", "--type", "journal", "--unframed", "--now", NOW, "JOURNAL_GLOBAL_TOKEN"]);
  assert.equal(allJournal.status, 0, allJournal.stderr);
  assert.match(allJournal.stdout, /\[Memory, 2026-11-20, all, journal, outbox\/journal\/2026-11-20\/brief\.md\]/);
  assert.match(allJournal.stdout, /JOURNAL_GLOBAL_TOKEN/);
  const envAll = run(dir, ["memory", "recall", "--env", "all", "JOURNAL_GLOBAL_TOKEN", "--unframed", "--now", NOW]);
  assert.equal(envAll.status, 0, envAll.stderr);
  assert.equal(envAll.stdout.includes("JOURNAL_GLOBAL_TOKEN"), false);
  const star = await recallMemory({ repoRoot: dir, env: "*", query: "JOURNAL_GLOBAL_TOKEN", now: NOW });
  assert.equal(star.length, 0);
  const shown = await recallMemory({ repoRoot: dir, allEnvs: true, query: "JOURNAL_GLOBAL_TOKEN", now: NOW });
  assert.equal(shown[0].environment, "all");
  const allDir = run(dir, ["memory", "recall", "--all-envs", "--unframed", "--now", NOW, "ALL_DIR_BRIEF_TOKEN"]);
  assert.equal(allDir.stdout.includes("ALL_DIR_BRIEF_TOKEN"), false);
  const nested = run(dir, ["memory", "recall", "--all-envs", "--unframed", "--now", NOW, "NESTED_BRIEF_TOKEN"]);
  assert.equal(nested.stdout.includes("NESTED_BRIEF_TOKEN"), false);

  const json = run(dir, ["memory", "recall", "--env", "prod", "--type", "ack", "ACK_TOKEN", "--json", "--now", NOW]);
  assert.equal(json.status, 0, json.stderr);
  assert.equal(json.stdout.includes(UNTRUSTED_MEMORY_BEGIN), false);
  assert.equal(json.stdout.includes(UNTRUSTED_MEMORY_END), false);
  const parsed = JSON.parse(json.stdout);
  assert.equal(parsed.length, 1);
  assert.equal(parsed[0].type, "ack");
  assert.equal(parsed[0].environment, "prod");
  assert.match(parsed[0].tag, /\[Memory, 2026-11-20, prod, ack, memory\/acks\.jsonl\]/);

  const framed = run(dir, ["memory", "recall", "--env", "prod", "ACK_TOKEN", "--now", NOW]);
  assert.equal(framed.stdout.startsWith(`${UNTRUSTED_MEMORY_BEGIN}\n`), true);
  assert.equal(framed.stdout.endsWith(`${UNTRUSTED_MEMORY_END}\n`), true);

  const badType = run(dir, ["memory", "recall", "--env", "prod", "--type", "secret", "TOKEN", "--now", NOW]);
  assert.equal(badType.status, 1);
  assert.match(badType.stderr, /--type is a comma-separated list/);
  const badJson = run(dir, ["memory", "recall", "--env", "prod", "--json", "no", "marker", "--now", NOW]);
  assert.equal(badJson.status, 1);
  assert.match(badJson.stderr, /--json takes no value/);
});

test("the index directory is mode 0700 and the database file is mode 0600", async () => {
  const dir = await repo();
  await writeSources(dir);
  const result = await reindexMemory({ repoRoot: dir });
  assert.ok(result.files >= 5);
  assert.ok(result.rows >= 5);
  const state = await stat(path.join(dir, ".state"));
  const file = await stat(path.join(dir, ".state", "memory-index.sqlite"));
  assert.equal(state.mode & 0o777, 0o700);
  assert.equal(file.mode & 0o777, 0o600);
  const printed = run(dir, ["memory", "reindex", "--json"]);
  assert.equal(printed.status, 0, printed.stderr);
  assert.equal(printed.stderr, "");
  const body = JSON.parse(printed.stdout);
  assert.equal(typeof body.files, "number");
  assert.equal(typeof body.rows, "number");
});

test("a memory index path that escapes .state is refused", async () => {
  const dir = await repo();
  const outside = await repo();
  await mkdir(path.join(dir, ".state"), { recursive: true });
  await rm(path.join(dir, ".state"), { recursive: true });
  await symlink(outside, path.join(dir, ".state"));
  await assert.rejects(() => recallMemory({ repoRoot: dir, env: "prod", query: "orders-sink", now: NOW }), /plain directory|stay inside \.state/);
  const linked = await lstat(path.join(dir, ".state"));
  assert.equal(linked.isSymbolicLink(), true);
});

test("chmod of an existing state directory is reapplied", async () => {
  const dir = await repo();
  await writeSources(dir);
  await mkdir(path.join(dir, ".state"), { recursive: true });
  await chmod(path.join(dir, ".state"), 0o755);
  await recallMemory({ repoRoot: dir, env: "prod", query: "DEC-2026-001", now: NOW });
  assert.equal((await stat(path.join(dir, ".state"))).mode & 0o777, 0o700);
});

test("recall rejects a bare --now, combined env flags, a limit outside 1 to 200, and a NUL query still runs", async () => {
  const dir = await repo();
  await writeSources(dir);
  const bareNow = run(dir, ["memory", "recall", "--env", "prod", "marker", "--now"]);
  assert.equal(bareNow.status, 1);
  assert.match(bareNow.stderr, /--now needs a value/);
  const both = run(dir, ["memory", "recall", "--env", "prod", "--all-envs", "--now", NOW, "marker"]);
  assert.equal(both.status, 1);
  assert.match(both.stderr, /not both/);
  for (const limit of ["0", "201"]) {
    const rejected = run(dir, ["memory", "recall", "--env", "prod", "--limit", limit, "marker", "--now", NOW]);
    assert.equal(rejected.status, 1, limit);
    assert.match(rejected.stderr, /from 1 to 200/);
  }
  const capped = run(dir, ["memory", "recall", "--env", "prod", "--limit", "200", "DEC-2026-001", "--unframed", "--now", NOW]);
  assert.equal(capped.status, 0, capped.stderr);
  assert.match(capped.stdout, /DEC-2026-001/);
  const match = escapeFtsQuery("marker\0 extra");
  assert.equal(match.includes("\0"), false);
  assert.match(match, /"marker"/);
  const nul = await recallMemory({ repoRoot: dir, env: "prod", query: "marker\0", now: NOW });
  assert.ok(nul.length >= 1);
  assert.match(nul.map((hit) => hit.snippet).join("\n"), /marker/);
});

test("an archive reason written on stg does not appear under prod", async () => {
  const dir = await repo();
  const memory = path.join(dir, "memory");
  await mkdir(memory, { recursive: true });
  const at = new Date("2026-11-20T10:00:00.000Z");
  const text = "stg note STG_NOTE_BODY";
  await addAgentNote(memory, text, at, { environment: "stg" });
  const id = noteId({ at: at.toISOString(), environment: "stg", text });
  const open = run(dir, ["memory", "recall", "--env", "stg", "STG_NOTE_BODY", "--unframed", "--now", NOW]);
  assert.equal(open.status, 0, open.stderr);
  assert.equal(open.stdout.includes("[archived]"), false);
  await appendNoteEvent(memory, id, { action: "archive", reason: "STG_ARCHIVE_REASON_TOKEN" }, new Date("2026-11-21T10:00:00.000Z"));
  const leaked = run(dir, ["memory", "recall", "--env", "prod", "STG_ARCHIVE_REASON_TOKEN", "--unframed", "--now", NOW]);
  assert.equal(leaked.status, 0, leaked.stderr);
  assert.equal(leaked.stdout.includes("STG_ARCHIVE_REASON_TOKEN"), false);
  const kept = run(dir, ["memory", "recall", "--env", "stg", "STG_ARCHIVE_REASON_TOKEN", "--unframed", "--now", NOW]);
  assert.equal(kept.status, 0, kept.stderr);
  assert.match(kept.stdout, /STG_ARCHIVE_REASON_TOKEN/);
  assert.match(kept.stdout, /\[archived\]/);
  const body = run(dir, ["memory", "recall", "--env", "stg", "STG_NOTE_BODY", "--unframed", "--now", NOW]);
  assert.match(body.stdout, /\[archived\]/);
  await appendFile(path.join(memory, "notes.jsonl"), `${JSON.stringify({ at: "2026-11-22T10:00:00.000Z", id: "deadbeef00", action: "archive", reason: "UNRESOLVED_NOTE_TOKEN" })}\n`);
  const unresolved = run(dir, ["memory", "recall", "--all-envs", "--unframed", "--now", NOW, "UNRESOLVED_NOTE_TOKEN"]);
  assert.equal(unresolved.status, 0, unresolved.stderr);
  assert.equal(unresolved.stdout.includes("UNRESOLVED_NOTE_TOKEN"), false);
});

test("inactive decisions, acks, and notes are marked and are not returned as active policy", async () => {
  const dir = await repo();
  const memory = path.join(dir, "memory");
  await mkdir(memory, { recursive: true });
  await writeFile(path.join(memory, "decisions.jsonl"), [
    JSON.stringify({ id: "DEC-2026-001", at: "2026-11-01T10:00:00.000Z", environment: "prod", status: "active", title: "OLD_POLICY_TOKEN", decision: "keep the old fence", because: "it was the rule" }),
    JSON.stringify({ id: "DEC-2026-002", at: "2026-11-20T10:00:00.000Z", environment: "prod", status: "active", title: "NEW_POLICY_TOKEN", decision: "keep the new fence", because: "the old one was replaced", supersedes: "DEC-2026-001" }),
    JSON.stringify({ id: "DEC-2026-003", at: "2026-11-20T11:00:00.000Z", environment: "prod", status: "reverted", title: "REVERTED_POLICY_TOKEN", decision: "undo the change", because: "it was wrong" }),
    JSON.stringify({ id: "DEC-2026-004", at: "2026-11-01T12:00:00.000Z", environment: "prod", status: "temporary", title: "TEMP_POLICY_TOKEN", decision: "hold the exception", because: "it expires", revisit_by: "2026-11-02" }),
  ].join("\n") + "\n");
  const oldPolicy = await recallMemory({ repoRoot: dir, env: "prod", query: "OLD_POLICY_TOKEN", now: NOW });
  assert.equal(oldPolicy.length, 1);
  assert.match(oldPolicy[0].snippet, /\[superseded by DEC-2026-002\]/);
  assert.equal(oldPolicy[0].snippet.includes("active"), false);
  const newPolicy = await recallMemory({ repoRoot: dir, env: "prod", query: "NEW_POLICY_TOKEN", now: NOW });
  assert.equal(newPolicy.length, 1);
  assert.equal(newPolicy[0].snippet.includes("[superseded"), false);
  assert.equal(newPolicy[0].snippet.includes("[reverted]"), false);
  const reverted = await recallMemory({ repoRoot: dir, env: "prod", query: "REVERTED_POLICY_TOKEN", now: NOW });
  assert.match(reverted[0].snippet, /\[reverted\]/);
  assert.equal(reverted[0].snippet.includes("active"), false);
  const temporary = await recallMemory({ repoRoot: dir, env: "prod", query: "TEMP_POLICY_TOKEN", now: NOW });
  assert.match(temporary[0].snippet, /overdue/);
  assert.equal(temporary[0].snippet.includes("[expired"), false);
  assert.equal(temporary[0].snippet.includes("[superseded"), false);

  await writeFile(path.join(memory, "acks.jsonl"), [
    JSON.stringify({ at: "2026-11-01T00:00:00.000Z", action: "ack", environment: "prod", key: "orders-sink", reason: "OLD_ACK_TOKEN", until: "2026-11-20T00:00:00.000Z" }),
    JSON.stringify({ at: "2026-11-20T00:00:00.000Z", action: "unack", environment: "prod", key: "orders-sink", reason: "LIFTED_ACK_TOKEN" }),
    JSON.stringify({ at: "2026-11-01T00:00:00.000Z", action: "ack", environment: "prod", key: "disk", reason: "EXPIRED_ACK_TOKEN", until: "2026-11-02T00:00:00.000Z" }),
    JSON.stringify({ at: "2026-11-20T00:00:00.000Z", action: "ack", environment: "prod", key: "lag", reason: "LIVE_ACK_TOKEN", until: "2026-12-31T00:00:00.000Z" }),
    JSON.stringify({ at: "2026-11-20T00:00:00.000Z", action: "ack", environment: "prod", key: "clock", reason: "CLOCK_ACK_TOKEN", until: "2026-12-15T00:00:00.000Z" }),
  ].join("\n") + "\n");
  const lifted = await recallMemory({ repoRoot: dir, env: "prod", query: "LIFTED_ACK_TOKEN", now: NOW });
  assert.match(lifted[0].snippet, /\[lifted\]/);
  const oldAck = await recallMemory({ repoRoot: dir, env: "prod", query: "OLD_ACK_TOKEN", now: NOW });
  assert.equal(oldAck.length, 0);
  const expiredAck = await recallMemory({ repoRoot: dir, env: "prod", query: "EXPIRED_ACK_TOKEN", now: NOW });
  assert.match(expiredAck[0].snippet, /\[expired 2026-11-02\]/);
  const liveAck = await recallMemory({ repoRoot: dir, env: "prod", query: "LIVE_ACK_TOKEN", now: NOW });
  assert.equal(liveAck[0].snippet.includes("[lifted]"), false);
  assert.equal(liveAck[0].snippet.includes("[expired"), false);
  const before = await recallMemory({ repoRoot: dir, env: "prod", query: "CLOCK_ACK_TOKEN", now: "2026-12-01T12:00:00.000Z" });
  assert.equal(before[0].snippet.includes("[expired"), false);
  const after = await recallMemory({ repoRoot: dir, env: "prod", query: "CLOCK_ACK_TOKEN", now: "2026-12-20T12:00:00.000Z" });
  assert.match(after[0].snippet, /\[expired 2026-12-15\]/);

  await addAgentNote(memory, "EXPIRE_NOTE_TOKEN", new Date("2026-11-01T10:00:00.000Z"), { environment: "prod", until: "2026-11-02" });
  await addAgentNote(memory, "PROMOTE_NOTE_TOKEN", new Date("2026-11-20T11:00:00.000Z"), { environment: "prod" });
  const promoteId = noteId({ at: "2026-11-20T11:00:00.000Z", environment: "prod", text: "PROMOTE_NOTE_TOKEN" });
  await appendNoteEvent(memory, promoteId, { action: "promote", to: "skill", ref: "skill:demo" }, new Date("2026-11-21T11:00:00.000Z"));
  const expiredNote = await recallMemory({ repoRoot: dir, env: "prod", query: "EXPIRE_NOTE_TOKEN", now: NOW });
  assert.match(expiredNote[0].snippet, /\[expired 2026-11-02\]/);
  const promoted = await recallMemory({ repoRoot: dir, env: "prod", query: "PROMOTE_NOTE_TOKEN", now: NOW });
  assert.match(promoted[0].snippet, /\[promoted\]/);
});

test("indexed text scrubs credential shapes and keeps the v0.2.0 correlation fields", async () => {
  const dir = await repo();
  const memory = path.join(dir, "memory");
  await mkdir(path.join(memory, "actions", "2026-11"), { recursive: true });
  await mkdir(path.join(memory, "incidents", "2026-11"), { recursive: true });
  await writeFile(path.join(memory, "decisions.jsonl"), `${JSON.stringify({
    id: "DEC-2026-009",
    at: "2026-11-20T10:00:00.000Z",
    environment: "prod",
    title: "SCRUB_TITLE_TOKEN",
    decision: "Authorization: Bearer abcdefghijklmnop password=hunter2 api_key=abcdefghi",
    because: "because",
  })}\n`);
  await writeFile(path.join(memory, "actions", "2026-11", "log.jsonl"), `${JSON.stringify({
    at: "2026-11-20T10:00:00.000Z",
    environment: "prod",
    kind: "health",
    summary: "ACTION_FIELDS_TOKEN",
    correlation_id: "CORR_ACTION_TOKEN",
    incident_id: "inc_demo.01",
    actor: "ACTOR_TOKEN",
    target: { cluster: "demo", namespace: "kafka", resource: "TARGET_RESOURCE_TOKEN" },
    post_check_ref: "POST_CHECK_TOKEN",
  })}\n`);
  await writeFile(path.join(memory, "incidents", "2026-11", "inc_demo.01.json"), `${JSON.stringify({
    id: "inc_demo.01",
    at: "2026-11-20T10:00:00.000Z",
    environment: "prod",
    root_cause: "INCIDENT_FIELDS_TOKEN",
    gitops_refs: ["GITOPS_REF_TOKEN"],
    correlation_ids: ["CORR_IDS_TOKEN"],
  })}\n`);
  const scrubbed = await recallMemory({ repoRoot: dir, env: "prod", query: "SCRUB_TITLE_TOKEN", now: NOW });
  assert.equal(scrubbed.length, 1);
  assert.match(scrubbed[0].snippet, /\[redacted\]/);
  assert.equal(scrubbed[0].snippet.includes("hunter2"), false);
  assert.equal(scrubbed[0].snippet.includes("abcdefghijklmnop"), false);
  assert.equal(scrubbed[0].snippet.includes("abcdefghi"), false);
  for (const token of ["CORR_ACTION_TOKEN", "ACTOR_TOKEN", "TARGET_RESOURCE_TOKEN", "POST_CHECK_TOKEN", "GITOPS_REF_TOKEN", "CORR_IDS_TOKEN"]) {
    const hit = await recallMemory({ repoRoot: dir, env: "prod", query: token, now: NOW });
    assert.equal(hit.length, 1, token);
    assert.match(hit[0].snippet, new RegExp(token));
  }
});

test("lifecycle words are not searchable, and a standalone superseded decision is not superseded by itself", async () => {
  const dir = await repo();
  const memory = path.join(dir, "memory");
  await mkdir(memory, { recursive: true });
  await addAgentNote(memory, "PLAIN_NOTE_TOKEN about the fence", new Date("2026-11-20T10:00:00.000Z"), { environment: "prod" });
  for (const query of ["life", "open"]) {
    const hit = await recallMemory({ repoRoot: dir, env: "prod", query, now: NOW });
    assert.equal(hit.length, 0, query);
  }
  const note = await recallMemory({ repoRoot: dir, env: "prod", query: "PLAIN_NOTE_TOKEN", now: NOW });
  assert.equal(note.length, 1);
  assert.equal(note[0].snippet.includes("[archived]"), false);
  assert.equal(note[0].snippet.includes("life"), false);

  await writeFile(path.join(memory, "decisions.jsonl"), `${JSON.stringify({
    id: "DEC-2026-010",
    at: "2026-11-20T10:00:00.000Z",
    environment: "prod",
    status: "superseded",
    title: "SOLO_SUPERSEDED_TOKEN",
    decision: "the fence was replaced",
    because: "no later row names a replacement",
  })}\n`);
  const solo = await recallMemory({ repoRoot: dir, env: "prod", query: "SOLO_SUPERSEDED_TOKEN", now: NOW });
  assert.equal(solo.length, 1);
  assert.match(solo[0].snippet, /\[superseded\]/);
  assert.equal(solo[0].snippet.includes("[superseded by"), false);
  assert.equal(solo[0].snippet.includes("superseded by DEC-2026-010"), false);
});

test("notes at the memory root are reindexed together when one file changes", async () => {
  const dir = await realpath(await repo());
  const at = new Date("2026-11-20T10:00:00.000Z");
  const text = "ROOT_NOTE_TOKEN about the fence";
  await addAgentNote(dir, text, at, { environment: "prod" });
  const open = await recallMemory({ repoRoot: dir, memoryDir: dir, env: "prod", query: "ROOT_NOTE_TOKEN", now: NOW });
  assert.equal(open.length, 1);
  assert.equal(open[0].snippet.includes("[archived]"), false);
  const id = noteId({ at: at.toISOString(), environment: "prod", text });
  await appendNoteEvent(dir, id, { action: "archive", reason: "ROOT_ARCHIVE_TOKEN" }, new Date("2026-11-21T10:00:00.000Z"));
  const archived = await recallMemory({ repoRoot: dir, memoryDir: dir, env: "prod", query: "ROOT_NOTE_TOKEN", now: NOW });
  assert.equal(archived.length, 1);
  assert.match(archived[0].snippet, /\[archived\]/);
  const reason = await recallMemory({ repoRoot: dir, memoryDir: dir, env: "stg", query: "ROOT_ARCHIVE_TOKEN", now: NOW });
  assert.equal(reason.length, 0);
});

test("a symlinked ancestor resolves like macOS /tmp and a symlinked memory directory does not", async () => {
  const parent = await repo();
  const realRoot = path.join(parent, "realRoot");
  const aliasParent = path.join(parent, "aliasParent");
  await mkdir(aliasParent, { recursive: true });
  await mkdir(realRoot, { recursive: true });
  await writeSources(realRoot);
  const aliasRoot = path.join(aliasParent, "via-link");
  await symlink(realRoot, aliasRoot);

  const fromAliasPaths = await reindexMemory({
    repoRoot: realRoot,
    memoryDir: path.join(aliasRoot, "memory"),
    outboxDir: path.join(aliasRoot, "outbox"),
  });
  const fromRealPaths = await reindexMemory({
    repoRoot: aliasRoot,
    memoryDir: path.join(realRoot, "memory"),
    outboxDir: path.join(realRoot, "outbox"),
  });
  assert.ok(fromAliasPaths.files >= 5);
  assert.deepEqual(fromRealPaths, fromAliasPaths);

  const query = { env: "prod", query: "marker", limit: 50, now: NOW };
  const hitsFromReal = await recallMemory({ ...query, repoRoot: realRoot, memoryDir: path.join(aliasRoot, "memory"), outboxDir: path.join(aliasRoot, "outbox") });
  const hitsFromAlias = await recallMemory({ ...query, repoRoot: aliasRoot, memoryDir: path.join(realRoot, "memory"), outboxDir: path.join(realRoot, "outbox") });
  assert.ok(hitsFromReal.length >= 1);
  assert.deepEqual(hitsFromAlias, hitsFromReal);

  const cliFromReal = run(realRoot, [
    "memory", "recall", "--env", "prod", "--limit", "50", "--json", "--now", NOW,
    "--memory", path.join(aliasRoot, "memory"),
    "--outbox", path.join(aliasRoot, "outbox"),
    "marker",
  ]);
  assert.equal(cliFromReal.status, 0, cliFromReal.stderr);
  assert.equal(cliFromReal.stderr, "");
  const cliFromAlias = run(aliasRoot, [
    "memory", "recall", "--env", "prod", "--limit", "50", "--json", "--now", NOW,
    "--memory", path.join(realRoot, "memory"),
    "--outbox", path.join(realRoot, "outbox"),
    "marker",
  ]);
  assert.equal(cliFromAlias.status, 0, cliFromAlias.stderr);
  assert.equal(cliFromAlias.stderr, "");
  assert.deepEqual(JSON.parse(cliFromReal.stdout), hitsFromReal);
  assert.deepEqual(JSON.parse(cliFromAlias.stdout), hitsFromReal);

  const outside = await repo();
  const outsideMemory = path.join(outside, "memory");
  await mkdir(outsideMemory, { recursive: true });
  await writeFile(path.join(outsideMemory, "decisions.jsonl"), `${JSON.stringify({ id: "DEC-OUT", at: "2026-11-20T10:00:00.000Z", environment: "prod", title: "Outside", decision: "OUTSIDE_LEAK_TOKEN must stay out.", because: "escape marker" })}\n`);
  const linkedRepo = await repo();
  await symlink(outsideMemory, path.join(linkedRepo, "memory"));
  const indexed = await reindexMemory({ repoRoot: linkedRepo });
  assert.equal(indexed.rows, 0);
  const leaked = await recallMemory({ repoRoot: linkedRepo, env: "prod", query: "OUTSIDE_LEAK_TOKEN", now: NOW });
  assert.equal(leaked.length, 0);
});

test("an acknowledgement without a key still expires or lifts", async () => {
  const dir = await repo();
  const memory = path.join(dir, "memory");
  await mkdir(memory, { recursive: true });
  await writeFile(path.join(memory, "acks.jsonl"), [
    JSON.stringify({ at: "2026-11-01T00:00:00.000Z", action: "ack", environment: "prod", reason: "LOOSE_EXPIRED_TOKEN", until: "2026-11-02T00:00:00.000Z" }),
    JSON.stringify({ at: "2026-11-20T00:00:00.000Z", action: "unack", environment: "prod", reason: "LOOSE_LIFTED_TOKEN" }),
  ].join("\n") + "\n");
  const expired = await recallMemory({ repoRoot: dir, env: "prod", query: "LOOSE_EXPIRED_TOKEN", now: NOW });
  assert.match(expired[0].snippet, /\[expired /);
  const lifted = await recallMemory({ repoRoot: dir, env: "prod", query: "LOOSE_LIFTED_TOKEN", now: NOW });
  assert.match(lifted[0].snippet, /\[lifted\]/);
});

const LABELED_PROSE = "Owned by the data team.";

async function labeledDashboardNote(dir, now) {
  const memory = path.join(dir, "memory");
  await mkdir(memory, { recursive: true });
  const configPath = path.join(dir, "clusters.json");
  await writeFile(configPath, JSON.stringify({
    environments: [{ name: "prod", trust: "read-only", kubeContext: "prod", namespace: "kafka" }],
  }));
  await recordNote({
    memoryPath: memory,
    configPath,
    now,
    environment: "prod",
    resource: "password",
    text: LABELED_PROSE,
  });
  return memory;
}

function assertFirstWordKept(hit) {
  assert.match(hit.snippet, /Owned by the data team/);
  assert.equal(hit.snippet.includes("[redacted]"), false);
}

test("recall finds a dashboard-labeled note by its first prose word", async () => {
  const dir = await repo();
  const written = "2026-01-01T10:00:00.000Z";
  await labeledDashboardNote(dir, new Date(written));

  const byFirst = await recallMemory({ repoRoot: dir, env: "prod", query: "Owned", now: NOW });
  assert.equal(byFirst.length, 1);
  assert.match(byFirst[0].source, /memory\/agent\.md$/);
  assertFirstWordKept(byFirst[0]);
  const byLater = await recallMemory({ repoRoot: dir, env: "prod", query: "team", now: NOW });
  assert.equal(byLater.length, 1);
  assertFirstWordKept(byLater[0]);

  const indexPath = path.join(dir, ".state", "memory-index.sqlite");
  const { DatabaseSync } = await import("node:sqlite");
  const db = new DatabaseSync(indexPath);
  db.exec("DELETE FROM docs");
  db.prepare("INSERT INTO docs(source_path, environment, record_type, at, body) VALUES (?, ?, ?, ?, ?)").run(
    "memory/agent.md", "prod", "note", written, "password: [redacted] by the data team.",
  );
  db.prepare("UPDATE meta SET value = ? WHERE key = 'schema_version'").run("5");
  db.close();
  const rebuilt = await recallMemory({ repoRoot: dir, env: "prod", query: "Owned", now: NOW });
  assert.equal(rebuilt.length, 1);
  assertFirstWordKept(rebuilt[0]);
});

test("recall finds an archived dashboard-labeled note by its first prose word", async () => {
  const dir = await repo();
  const written = "2026-01-01T10:00:00.000Z";
  const memory = await labeledDashboardNote(dir, new Date(written));
  const id = noteId({ at: written, environment: "prod", text: `password: ${LABELED_PROSE}` });
  await appendNoteEvent(memory, id, { action: "archive", reason: "retired" }, new Date("2026-01-02T10:00:00.000Z"));
  const moved = await archiveColdMemory(memory, { now: new Date(NOW) });
  assert.equal(moved.moved.notes, 1);
  const archivedFile = path.join(memory, "archive", "2026-Q1", "notes.jsonl");
  const rows = (await readFile(archivedFile, "utf8")).trim().split("\n").map((line) => JSON.parse(line));
  const row = rows.find((item) => item.kind === "note");
  assert.equal(row.labeled, true);
  assert.equal(row.text, `password: ${LABELED_PROSE}`);
  assert.equal((await readFile(path.join(memory, "agent.md"), "utf8")).includes("Owned"), false);

  const byFirst = await recallMemory({ repoRoot: dir, env: "prod", query: "Owned", now: NOW });
  assert.equal(byFirst.length, 1);
  assert.match(byFirst[0].source, /memory\/archive\/2026-Q1\/notes\.jsonl$/);
  assertFirstWordKept(byFirst[0]);
  const byLater = await recallMemory({ repoRoot: dir, env: "prod", query: "data", now: NOW });
  assert.equal(byLater.length, 1);
  assertFirstWordKept(byLater[0]);

  await appendFile(archivedFile, `${JSON.stringify({
    kind: "note",
    id: "neighbor-field",
    at: "2026-01-03T10:00:00.000Z",
    environment: "prod",
    text: `password: ${LABELED_PROSE}`,
    state: "archived",
    reason: "password=hunter2",
    labeled: true,
    to: "",
    ref: "",
    changedAt: "2026-01-03T10:00:00.000Z",
  })}\n`);
  const hidden = await recallMemory({ repoRoot: dir, env: "prod", query: "hunter2", now: NOW });
  assert.equal(hidden.length, 0);
  const kept = await recallMemory({ repoRoot: dir, env: "prod", query: "Owned", now: NOW });
  assert.equal(kept.length, 2);
  for (const hit of kept) assert.match(hit.snippet, /Owned by the data team/);
  const neighbor = kept.find((hit) => hit.snippet.includes("[redacted]"));
  assert.ok(neighbor);
  assert.equal(neighbor.snippet.includes("hunter2"), false);
});

test("a linked event whose text differs from the note does not keep the note label", async () => {
  const dir = await repo();
  const written = "2026-01-01T10:00:00.000Z";
  const memory = await labeledDashboardNote(dir, new Date(written));
  const id = noteId({ at: written, environment: "prod", text: `password: ${LABELED_PROSE}` });
  await writeFile(path.join(memory, "notes.jsonl"), `${JSON.stringify({
    at: "2026-01-02T10:00:00.000Z",
    id,
    action: "archive",
    environment: "prod",
    text: "password: KeptMarker beside the fence.",
    reason: "hand edited",
  })}\n`);

  const marker = await recallMemory({ repoRoot: dir, env: "prod", query: "KeptMarker", now: NOW });
  assert.equal(marker.length, 0);
  const later = await recallMemory({ repoRoot: dir, env: "prod", query: "fence", now: NOW });
  assert.equal(later.length, 1);
  assert.match(later[0].source, /memory\/notes\.jsonl$/);
  assert.match(later[0].snippet, /\[redacted\]/);
  assert.equal(later[0].snippet.includes("KeptMarker"), false);
  const note = await recallMemory({ repoRoot: dir, env: "prod", query: "Owned", now: NOW });
  assert.equal(note.length, 1);
  assertFirstWordKept(note[0]);

  const indexPath = path.join(dir, ".state", "memory-index.sqlite");
  const { DatabaseSync } = await import("node:sqlite");
  const db = new DatabaseSync(indexPath);
  db.prepare("INSERT INTO docs(source_path, environment, record_type, at, body) VALUES (?, ?, ?, ?, ?)").run(
    "memory/notes.jsonl", "prod", "note", "2026-01-02T10:00:00.000Z", "password: KeptMarker beside the fence.",
  );
  db.prepare("UPDATE meta SET value = ? WHERE key = 'schema_version'").run("6");
  db.close();
  const rebuilt = await recallMemory({ repoRoot: dir, env: "prod", query: "KeptMarker", now: NOW });
  assert.equal(rebuilt.length, 0);
});
