import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import {
  addAgentNote,
  appendAck,
  appendDecision,
  appendFlag,
  buildMemoryBrief,
  curateFlags,
  digestSourceHash,
  listOpenNotes,
  memoryPaths,
  readJournal,
  UNTRUSTED_MEMORY_BEGIN,
  UNTRUSTED_MEMORY_END,
  writeDigest,
} from "../src/memory.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const NOW = new Date("2026-11-20T10:00:00.000Z");
const DAY = "2026-11-20";

function run(args) {
  return spawnSync(process.execPath, ["src/cli.mjs", ...args], { cwd: root, encoding: "utf8" });
}

function applies(row, environment) {
  const name = String(row?.environment ?? "").trim();
  return name === "" || name === environment;
}

async function directory() {
  return mkdtemp(path.join(tmpdir(), "kafka-sre-brief-"));
}

test("prod brief keeps prod and global records, drops other environments, and drops what has expired", async () => {
  const dir = await directory();
  const early = new Date("2026-11-01T10:00:00.000Z");
  await appendAck(dir, { environment: "prod", key: "KafkaConnector|old", reason: "EXPIRED_ACK_MARKER", days: 1 }, early);
  await appendAck(dir, { environment: "prod", key: "KafkaConnector|live", reason: "LIVE_ACK_MARKER", days: 30 }, new Date("2026-11-18T10:00:00.000Z"));
  await appendAck(dir, { environment: "dev", key: "KafkaConnector|dev", reason: "DEV_ACK_MARKER", days: 30 }, NOW);
  await appendAck(dir, { environment: "stg", key: "KafkaConnector|stg", reason: "STG_ACK_MARKER", days: 30 }, NOW);

  await appendDecision(dir, {
    topic: "infra", title: "Global fence", decision: "GLOBAL_DECISION_MARKER", because: "it applies everywhere", environment: "",
  }, new Date("2026-11-20T09:00:00.000Z"));
  await appendDecision(dir, {
    topic: "infra", title: "Prod fence", decision: "PROD_DECISION_MARKER", because: "prod stays read-only", environment: "prod",
  }, NOW);
  await appendDecision(dir, {
    topic: "infra", title: "Late fence", decision: "LATE_DECISION_MARKER", because: "the clock crossed midnight in Warsaw", environment: "prod",
  }, new Date("2026-11-20T23:30:00.000Z"));
  await appendDecision(dir, {
    topic: "infra", title: "Dev fence", decision: "DEV_DECISION_MARKER", because: "dev only", environment: "dev",
  }, NOW);
  await appendDecision(dir, {
    topic: "infra", title: "Stg fence", decision: "STG_DECISION_MARKER", because: "stg only", environment: "stg",
  }, NOW);

  await addAgentNote(dir, "EXPIRED_NOTE_MARKER", early, { environment: "prod", until: "2026-11-02" });
  await addAgentNote(dir, "GLOBAL_NOTE_MARKER", NOW, {});
  await addAgentNote(dir, "OPEN_NOTE_MARKER", new Date("2026-11-20T11:00:00.000Z"), { environment: "prod" });
  await addAgentNote(dir, "DEV_NOTE_MARKER", NOW, { environment: "dev" });
  await addAgentNote(dir, "STG_NOTE_MARKER", NOW, { environment: "stg" });
  await writeDigest(dir, "prod", { text: "STALE_DIGEST_MARKER", sourceHash: "not-the-hash", now: NOW });
  await writeDigest(dir, "stg", { text: "STG_DIGEST_MARKER", sourceHash: "also-stale", now: NOW });

  await appendFlag(dir, { kind: "skill", title: "Prod procedure", detail: "Write the prod connector check down.", environment: "prod" }, NOW);
  await appendFlag(dir, { kind: "gap", title: "Prod gap", detail: "The prod report has no disk check.", environment: "prod" }, NOW);
  await appendFlag(dir, { kind: "gap", title: "Dev gap", detail: "The dev report has no disk check.", environment: "dev" }, NOW);
  await appendFlag(dir, { kind: "gap", title: "Global gap", detail: "No environment is named on this gap.", environment: "" }, NOW);
  await curateFlags(dir, { now: NOW, noLlm: true, limit: 1 });

  const text = await buildMemoryBrief(dir, { env: "prod", now: NOW });
  const again = await buildMemoryBrief(dir, { env: "prod", now: NOW });
  assert.equal(again, text, "the same files and clock produce the same text");
  assert.equal(text.startsWith(UNTRUSTED_MEMORY_BEGIN), true);
  assert.equal(text.endsWith(UNTRUSTED_MEMORY_END), true);
  assert.match(text, /\[Memory, 2026-11-20, prod\]/);
  assert.match(text, /\[Memory, 2026-11-20, global\]/);
  assert.match(text, /\[Memory, 2026-11-21, prod\]/);
  assert.match(text, /LIVE_ACK_MARKER/);
  assert.match(text, /GLOBAL_DECISION_MARKER/);
  assert.match(text, /PROD_DECISION_MARKER/);
  assert.match(text, /LATE_DECISION_MARKER/);
  assert.match(text, /GLOBAL_NOTE_MARKER/);
  assert.match(text, /OPEN_NOTE_MARKER/);
  assert.match(text, /1 open flag, 0 pending proposals/);
  assert.match(text, /1 open flag, 1 pending proposal/);
  for (const absent of [
    "EXPIRED_ACK_MARKER", "DEV_ACK_MARKER", "STG_ACK_MARKER",
    "DEV_DECISION_MARKER", "STG_DECISION_MARKER",
    "EXPIRED_NOTE_MARKER", "DEV_NOTE_MARKER", "STG_NOTE_MARKER",
    "STALE_DIGEST_MARKER", "STG_DIGEST_MARKER", "Dev gap", "dev report",
  ]) {
    assert.equal(text.includes(absent), false, absent);
  }

  const liveAt = text.indexOf("LIVE_ACK_MARKER");
  const globalDecision = text.indexOf("GLOBAL_DECISION_MARKER");
  const prodDecision = text.indexOf("PROD_DECISION_MARKER");
  const lateDecision = text.indexOf("LATE_DECISION_MARKER");
  const globalNote = text.indexOf("GLOBAL_NOTE_MARKER");
  const openNote = text.indexOf("OPEN_NOTE_MARKER");
  const globalFlags = text.indexOf("1 open flag, 0 pending proposals");
  const prodFlags = text.indexOf("1 open flag, 1 pending proposal");
  assert.ok(liveAt < globalDecision && globalDecision < prodDecision && prodDecision < lateDecision);
  assert.ok(lateDecision < globalNote && globalNote < openNote);
  assert.ok(openNote < globalFlags && globalFlags < prodFlags);

  const wide = await buildMemoryBrief(dir, { allEnvs: true, now: NOW });
  assert.match(wide, /DEV_NOTE_MARKER/);
  assert.match(wide, /STG_DECISION_MARKER/);
  assert.match(wide, /\[Memory, 2026-11-20, dev\]/);
  assert.match(wide, /\[Memory, 2026-11-20, stg\]/);
});

test("a stale digest is ignored and a hash-fresh digest replaces the notes it summarizes", async () => {
  const dir = await directory();
  await appendDecision(dir, {
    topic: "architecture", title: "Keep the fence", decision: "PROD_DECISION_KEEP", because: "it was chosen on purpose", environment: "prod",
  }, NOW);
  await addAgentNote(dir, "GLOBAL_NOTE_SUMMARIZED", NOW, {});
  await addAgentNote(dir, "PROD_NOTE_SUMMARIZED", NOW, { environment: "prod" });
  await addAgentNote(dir, "STG_NOTE_STAYS", NOW, { environment: "stg" });
  await writeDigest(dir, "prod", { text: "STALE_DIGEST_MARKER", sourceHash: "stale", now: NOW });

  const stale = await buildMemoryBrief(dir, { env: "prod", now: NOW });
  assert.match(stale, /PROD_NOTE_SUMMARIZED/);
  assert.match(stale, /GLOBAL_NOTE_SUMMARIZED/);
  assert.match(stale, /PROD_DECISION_KEEP/);
  assert.equal(stale.includes("STALE_DIGEST_MARKER"), false);
  assert.equal(stale.includes("STG_NOTE_STAYS"), false);

  const decisions = (await readJournal(memoryPaths(dir).decisions)).filter((row) => applies(row, "prod")).slice(-40);
  const notes = (await listOpenNotes(dir, NOW)).filter((row) => applies(row, "prod")).slice(-40);
  const hash = digestSourceHash({ decisions, notes });
  await writeDigest(dir, "prod", { text: "FRESH_DIGEST_MARKER", sourceHash: hash, now: NOW });

  const fresh = await buildMemoryBrief(dir, { env: "prod", now: NOW });
  assert.match(fresh, /FRESH_DIGEST_MARKER/);
  assert.match(fresh, /PROD_DECISION_KEEP/);
  assert.equal(fresh.includes("PROD_NOTE_SUMMARIZED"), false);
  assert.equal(fresh.includes("GLOBAL_NOTE_SUMMARIZED"), false);
  assert.equal(fresh.includes("STALE_DIGEST_MARKER"), false);

  const wide = await buildMemoryBrief(dir, { allEnvs: true, now: NOW });
  assert.match(wide, /FRESH_DIGEST_MARKER/);
  assert.match(wide, /STG_NOTE_STAYS/);
  assert.equal(wide.includes("PROD_NOTE_SUMMARIZED"), false);
});

test("a tight budget stays inside maxTokens * 4 characters and names how many records were left out", async () => {
  const dir = await directory();
  const total = 30;
  for (let i = 0; i < total; i += 1) {
    const at = new Date(NOW.getTime() + i * 1000);
    await appendAck(dir, {
      environment: "prod",
      key: `KafkaConnector|${String(i).padStart(2, "0")}`,
      reason: `REASON_${String(i).padStart(2, "0")}_${"x".repeat(80)}`,
      days: 7,
    }, at);
  }
  const maxTokens = 100;
  const text = await buildMemoryBrief(dir, { env: "prod", now: NOW, maxTokens });
  const printed = `${text}\n`;
  assert.ok(printed.length <= maxTokens * 4, `printed ${printed.length}`);
  assert.equal(Math.ceil(printed.length / 4) <= maxTokens, true);
  const match = /\+(\d+) more items omitted by token budget/.exec(text);
  assert.ok(match, text);
  const tags = text.split("\n").filter((line) => line.startsWith("[Memory,"));
  assert.equal(tags.length + Number(match[1]), total);
  assert.ok(Number(match[1]) > 0);
  assert.equal(text.startsWith(UNTRUSTED_MEMORY_BEGIN), true);

  const bare = await buildMemoryBrief(dir, { env: "prod", now: NOW, maxTokens, unframed: true });
  assert.equal(bare.includes(UNTRUSTED_MEMORY_BEGIN), false);
  assert.equal(bare.includes(UNTRUSTED_MEMORY_END), false);
  assert.match(bare, /\+(\d+) more items omitted by token budget/);
  assert.ok(`${bare}\n`.length <= maxTokens * 4);

  const json = await buildMemoryBrief(dir, { env: "prod", now: NOW, maxTokens, json: true });
  assert.equal(json.includes(UNTRUSTED_MEMORY_BEGIN), false);
  assert.equal(json.includes(UNTRUSTED_MEMORY_END), false);
  assert.match(json, /\+(\d+) more items omitted by token budget/);
  assert.ok(`${json}\n`.length <= maxTokens * 4);
  const parsed = JSON.parse(json);
  assert.equal(parsed.omitted, parsed.items.length === 0 ? total : total - parsed.items.length);
  assert.equal(parsed.footer, `+${parsed.omitted} more items omitted by token budget`);
});

test("the text form is framed, and json and unframed keep the tag without the delimiters", async () => {
  const dir = await directory();
  await appendDecision(dir, {
    topic: "infra", title: "Prod fence", decision: "PROD_DECISION_MARKER", because: "prod stays read-only", environment: "prod",
  }, NOW);
  const text = await buildMemoryBrief(dir, { env: "prod", now: NOW });
  assert.equal(text.split("\n")[0], UNTRUSTED_MEMORY_BEGIN);
  assert.equal(text.split("\n").at(-1), UNTRUSTED_MEMORY_END);
  assert.match(text, new RegExp(`\\[Memory, ${DAY}, prod\\]`));

  const bare = await buildMemoryBrief(dir, { env: "prod", now: NOW, unframed: true });
  assert.equal(bare.includes(UNTRUSTED_MEMORY_BEGIN), false);
  assert.equal(bare.includes(UNTRUSTED_MEMORY_END), false);
  assert.match(bare, new RegExp(`\\[Memory, ${DAY}, prod\\]`));

  const json = JSON.parse(await buildMemoryBrief(dir, { env: "prod", now: NOW, json: true }));
  assert.equal(JSON.stringify(json).includes(UNTRUSTED_MEMORY_BEGIN), false);
  assert.equal(json.omitted, 0);
  assert.equal(json.items.length, 1);
  assert.equal(json.items[0].tag, `[Memory, ${DAY}, prod]`);
  assert.match(json.items[0].text, /PROD_DECISION_MARKER/);
});

test("an empty or missing memory directory says there is nothing to brief", async () => {
  const dir = await directory();
  const missing = path.join(dir, "missing");
  for (const target of [dir, missing]) {
    const text = await buildMemoryBrief(target, { env: "prod", now: NOW });
    assert.equal(text, "There is nothing to brief.");
    const json = JSON.parse(await buildMemoryBrief(target, { env: "prod", now: NOW, json: true }));
    assert.equal(json.text, "There is nothing to brief.");
    assert.deepEqual(json.items, []);
  }
});

test("maxTokens below 100 or above 4000 is an error, and a missing environment is an error", async () => {
  const dir = await directory();
  await assert.rejects(() => buildMemoryBrief(dir, { env: "prod", maxTokens: 99 }), /100 to 4000/);
  await assert.rejects(() => buildMemoryBrief(dir, { env: "prod", maxTokens: 4001 }), /100 to 4000/);
  await assert.rejects(() => buildMemoryBrief(dir, { env: "prod", maxTokens: 100.5 }), /100 to 4000/);
  await assert.rejects(() => buildMemoryBrief(dir, { now: NOW }), /--env/);
  assert.equal(await buildMemoryBrief(dir, { env: "prod", maxTokens: 100, now: NOW }), "There is nothing to brief.");
  assert.equal(await buildMemoryBrief(dir, { env: "prod", maxTokens: 4000, now: NOW }), "There is nothing to brief.");
});

test("the CLI requires --env unless --all-envs is set, and it writes nothing on that error", async () => {
  const dir = await directory();
  await appendDecision(dir, {
    topic: "infra", title: "Dev fence", decision: "DEV_DECISION_MARKER", because: "dev only", environment: "dev",
  }, NOW);
  await appendDecision(dir, {
    topic: "infra", title: "Prod fence", decision: "PROD_DECISION_MARKER", because: "prod stays read-only", environment: "prod",
  }, NOW);

  const missing = run(["memory", "brief", "--memory", dir, "--now", NOW.toISOString()]);
  assert.notEqual(missing.status, 0);
  assert.equal(missing.stdout, "");
  assert.match(missing.stderr, /--env/);

  for (const value of ["99", "4001", "50", "800.5"]) {
    const bad = run(["memory", "brief", "--env", "prod", "--memory", dir, "--max-tokens", value, "--now", NOW.toISOString()]);
    assert.notEqual(bad.status, 0, value);
    assert.equal(bad.stdout, "", value);
    assert.match(bad.stderr, /100 to 4000/);
  }

  const prod = run(["memory", "brief", "--env", "prod", "--memory", dir, "--now", NOW.toISOString()]);
  assert.equal(prod.status, 0, prod.stderr);
  assert.match(prod.stdout, new RegExp(`\\[Memory, ${DAY}, prod\\]`));
  assert.equal(prod.stdout.includes(UNTRUSTED_MEMORY_BEGIN), true);
  assert.equal(prod.stdout.includes("DEV_DECISION_MARKER"), false);
  assert.ok(prod.stdout.length <= 800 * 4);

  const json = run(["memory", "brief", "--env", "prod", "--memory", dir, "--json", "--now", NOW.toISOString()]);
  assert.equal(json.status, 0, json.stderr);
  assert.equal(json.stdout.includes(UNTRUSTED_MEMORY_BEGIN), false);
  assert.equal(json.stdout.includes(UNTRUSTED_MEMORY_END), false);
  const parsed = JSON.parse(json.stdout);
  assert.equal(parsed.items[0].tag, `[Memory, ${DAY}, prod]`);

  const bare = run(["memory", "brief", "--env", "prod", "--memory", dir, "--unframed", "--now", NOW.toISOString()]);
  assert.equal(bare.status, 0, bare.stderr);
  assert.equal(bare.stdout.includes(UNTRUSTED_MEMORY_BEGIN), false);
  assert.match(bare.stdout, new RegExp(`\\[Memory, ${DAY}, prod\\]`));

  const wide = run(["memory", "brief", "--all-envs", "--memory", dir, "--now", NOW.toISOString()]);
  assert.equal(wide.status, 0, wide.stderr);
  assert.match(wide.stdout, /DEV_DECISION_MARKER/);
  assert.match(wide.stdout, /PROD_DECISION_MARKER/);

  const empty = run(["memory", "brief", "--env", "prod", "--memory", path.join(dir, "missing")]);
  assert.equal(empty.status, 0, empty.stderr);
  assert.match(empty.stdout, /nothing to brief/);
});

test("the session prompt and the contract files treat memory as historical context", async () => {
  const prompt = await readFile(path.join(root, ".pi/APPEND_SYSTEM.md"), "utf8");
  assert.equal(prompt.includes("memory/index.json"), false);
  assert.equal(prompt.includes("memory/decisions.jsonl"), false);
  assert.match(prompt, /node src\/cli\.mjs memory brief --env <env>/);
  assert.match(prompt, /memory brief --all-envs/);
  assert.match(prompt, /never Observed live state/);
  assert.match(prompt, /never overrides Cited pinned docs or ontology/);
  assert.match(prompt, /\[Memory, date, env\]/);
  assert.match(prompt, /Insufficient live evidence — run <read-only check> first/);
  assert.match(prompt, /node src\/cli\.mjs memory decision/);
  assert.match(prompt, /memory\/agent\.md/);
  assert.match(prompt, /memory flag --kind gap\|wrong\|skill/);
  assert.match(prompt, /memory curate/);
  assert.match(prompt, /memory accept <id>/);
  for (const file of ["AGENTS.md", "CLAUDE.md", "skills/knowledge-base/SKILL.md"]) {
    const text = await readFile(path.join(root, file), "utf8");
    assert.match(text, /never Observed live state/, file);
    assert.match(text, /never overrides Cited pinned docs or ontology/, file);
    assert.match(text, /\[Memory, date, env\]/, file);
    assert.match(text, /Insufficient live evidence — run <read-only check> first/, file);
  }
});
