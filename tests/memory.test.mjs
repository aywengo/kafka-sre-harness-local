import assert from "node:assert/strict";
import { access, mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import {
  acceptProposal,
  addAgentNote,
  appendAction,
  appendDecision,
  appendFlag,
  curateFlags,
  memoryPaths,
  scrub,
  showMemory,
} from "../src/memory.mjs";
import { appendAck, listActiveAcks } from "../src/memory.mjs";

const NOW = new Date("2026-11-20T18:00:00.000Z");

test("scrub drops tokens, webhooks, and PEM bodies", () => {
  const text = scrub([
    "kubectl --token s3cret get secret",
    "https://hooks.slack.com/services/T00/B00/xxx",
    "xoxb-test-token",
    "-----BEGIN CERTIFICATE-----\nSHOULD_NOT_APPEAR\n-----END CERTIFICATE-----",
  ].join("\n"));
  assert.equal(text.includes("s3cret"), false);
  assert.equal(text.includes("hooks.slack.com"), false);
  assert.equal(text.includes("xoxb-test-token"), false);
  assert.equal(text.includes("SHOULD_NOT_APPEAR"), false);
  assert.match(text, /\[redacted\]/);
});

test("actions land in a month folder and the indexes point at them", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-memory-"));
  const files = memoryPaths(dir);
  await appendAction(dir, {
    kind: "health",
    environment: "prod",
    summary: "strimzi-health live findings 0",
    ref: "outbox/prod.md",
  }, NOW);
  await appendAction(dir, {
    kind: "health",
    environment: "demo",
    summary: "strimzi-health live findings 1",
  }, new Date("2026-12-01T00:30:00.000Z"));
  const november = await readFile(path.join(dir, "actions", "2026-11", "log.jsonl"), "utf8");
  const december = await readFile(path.join(dir, "actions", "2026-12", "log.jsonl"), "utf8");
  assert.match(november, /health/);
  assert.match(november, /prod/);
  assert.equal(november.includes("demo"), false);
  assert.match(december, /demo/);
  const actionsIndex = JSON.parse(await readFile(files.actionsIndex, "utf8"));
  assert.equal(actionsIndex.shard, "month");
  assert.equal(actionsIndex.latest, "2026-12");
  assert.deepEqual(actionsIndex.months.map((item) => item.file), ["2026-11/log.jsonl", "2026-12/log.jsonl"]);
  const rootIndex = JSON.parse(await readFile(files.index, "utf8"));
  assert.equal(rootIndex.actions, "actions/index.json");
  const shown = await showMemory(dir, 1);
  assert.match(shown, /health demo/);
  assert.equal(shown.includes("health prod"), false);
  await appendDecision(dir, {
    topic: "infrastructure",
    title: "Keep payments read-only",
    decision: "The payments environment stays read-only.",
    because: "Allow-all is only for the lab context.",
    environment: "prod",
  }, NOW);
  await addAgentNote(dir, "Paste Findings. Leave the Model section in the outbox.", NOW);
  await addAgentNote(dir, "Ask which environment when a message names two.", NOW);
  const full = await showMemory(dir, 10);
  assert.match(full, /## Actions/);
  assert.match(full, /health prod/);
  assert.match(full, /## Decisions/);
  assert.match(full, /infra prod: Keep payments read-only/);
  assert.match(full, /because Allow-all is only for the lab context/);
  assert.match(full, /## Agent/);
  assert.match(full, /Paste Findings/);
  assert.match(full, /Ask which environment/);
  const agent = await readFile(memoryPaths(dir).agent, "utf8");
  assert.match(agent, /^# Agent memory/);
  await assert.rejects(
    () => appendDecision(dir, { topic: "yolo", title: "a", decision: "b", because: "c" }),
    /architecture or infra/,
  );
});

test("flag curate and accept create a new skill without overwriting protected ones", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-factory-"));
  const repoRoot = await mkdtemp(path.join(tmpdir(), "kafka-sre-repo-"));
  await mkdir(path.join(repoRoot, ".claude", "skills"), { recursive: true });
  await mkdir(path.join(repoRoot, ".pi", "skills"), { recursive: true });

  const flag = await appendFlag(dir, {
    kind: "skill",
    title: "rolling-update-check",
    detail: "Check Strimzi rolling update progress from pod Ready conditions.",
  }, NOW);
  assert.equal(flag.status, "open");
  assert.match(flag.id, /skill-rolling-update-check$/);

  const created = await curateFlags(dir, { now: NOW, noLlm: true });
  assert.equal(created.length, 1);
  assert.equal(created[0].target, ".claude/skills/rolling-update-check");
  const proposal = await readFile(path.join(dir, "proposals", `${flag.id}.md`), "utf8");
  assert.match(proposal, /Target: \.claude\/skills\/rolling-update-check/);
  assert.match(proposal, /Check Strimzi rolling update/);
  const shown = await showMemory(dir, 10);
  assert.match(shown, /## Flags/);
  assert.match(shown, /proposed skill/);
  assert.match(shown, /## Proposals/);

  const accepted = await acceptProposal(dir, flag.id, { repoRoot, now: NOW });
  assert.equal(accepted.target, ".claude/skills/rolling-update-check");
  await access(path.join(repoRoot, ".claude", "skills", "rolling-update-check", "SKILL.md"));

  await appendFlag(dir, {
    kind: "skill",
    title: "kafka-sre",
    detail: "Must not overwrite the driver skill.",
  }, NOW);
  const protectedCreated = await curateFlags(dir, { now: NOW, noLlm: true });
  assert.equal(protectedCreated.length, 1);
  await assert.rejects(
    () => acceptProposal(dir, protectedCreated[0].id, { repoRoot, now: NOW }),
    /protected skill/,
  );

  await appendFlag(dir, {
    kind: "gap",
    title: "under-replication count",
    detail: "The report does not include broker under-replicated partition counts.",
  }, NOW);
  const gap = await curateFlags(dir, { now: NOW, noLlm: true });
  assert.equal(gap[0].target.startsWith(".pi/skills/"), true);

  await writeFile(path.join(dir, "proposals", "evil.md"), "Target: ../etc/passwd\n", "utf8");
  await assert.rejects(
    () => acceptProposal(dir, "evil", { repoRoot, now: NOW }),
    /Target under \.claude\/skills or \.pi\/skills|invalid/,
  );
});

test("acknowledgements: active until they expire or are lifted, validated, and scrubbed", async () => {
  const { mkdtemp, readFile } = await import("node:fs/promises");
  const { tmpdir } = await import("node:os");
  const pathModule = (await import("node:path")).default;
  const dir = await mkdtemp(pathModule.join(tmpdir(), "kafka-sre-acks-"));
  const t0 = new Date("2026-11-24T06:00:00Z");
  const day = 86_400_000;

  const entry = await appendAck(dir, { environment: "stg", key: "KafkaConnector|x", label: "x", reason: "owned upstream", by: "rome" }, t0);
  assert.equal(entry.until, new Date(t0.getTime() + 7 * day).toISOString(), "7 days by default");
  assert.equal((await listActiveAcks(dir, t0)).length, 1);
  assert.equal((await listActiveAcks(dir, new Date(t0.getTime() + 8 * day))).length, 0, "expired");

  await appendAck(dir, { environment: "stg", key: "KafkaConnector|y", reason: "known", days: 1 }, t0);
  assert.equal((await listActiveAcks(dir, new Date(t0.getTime() + 2 * day))).map((row) => row.key).join(), "KafkaConnector|x");

  await appendAck(dir, { environment: "stg", key: "KafkaConnector|x", action: "unack" }, new Date(t0.getTime() + 1000));
  assert.equal((await listActiveAcks(dir, t0)).some((row) => row.key === "KafkaConnector|x"), false, "lifted");

  // The same cause in another environment is a separate acknowledgement.
  await appendAck(dir, { environment: "dev", key: "KafkaConnector|x", reason: "dev only" }, t0);
  assert.deepEqual((await listActiveAcks(dir, t0)).map((row) => row.environment).sort(), ["dev", "stg"]);

  await assert.rejects(() => appendAck(dir, { environment: "stg", key: "k" }, t0), /needs a reason/);
  await assert.rejects(() => appendAck(dir, { environment: "", key: "k", reason: "r" }, t0), /needs an environment/);
  await assert.rejects(() => appendAck(dir, { environment: "stg", key: "", reason: "r" }, t0), /needs a cause/);
  await assert.rejects(() => appendAck(dir, { environment: "stg", key: "k", reason: "r", days: 31 }, t0), /1 to 30 days/);
  await assert.rejects(() => appendAck(dir, { environment: "stg", key: "k", reason: "r", days: 0 }, t0), /1 to 30 days/);

  await appendAck(dir, { environment: "stg", key: "k", reason: "token xoxb-1234567890-secret here" }, t0);
  assert.equal((await readFile(pathModule.join(dir, "acks.jsonl"), "utf8")).includes("xoxb-1234567890"), false);
});

test("a note and a flag detail longer than a log field are kept whole, up to 2000, and still scrubbed", async () => {
  const { mkdtemp, readFile } = await import("node:fs/promises");
  const { tmpdir } = await import("node:os");
  const pathModule = (await import("node:path")).default;
  const { addAgentNote, appendFlag, MAX_FREE_TEXT, redactSecrets, scrub } = await import("../src/memory.mjs");
  const dir = await mkdtemp(pathModule.join(tmpdir(), "kafka-sre-long-"));

  assert.equal(MAX_FREE_TEXT, 2000);
  await addAgentNote(dir, "N".repeat(1500));
  assert.equal(((await readFile(pathModule.join(dir, "agent.md"), "utf8")).match(/N+/) ?? [""])[0].length, 1500, "the note is not cut at 400");

  const flag = await appendFlag(dir, { kind: "gap", title: "t", detail: `${"D".repeat(1500)} xoxb-1234567890-secret` });
  assert.ok(flag.detail.startsWith("D".repeat(1500)));
  assert.equal(flag.detail.includes("xoxb-1234567890"), false, "still scrubbed");

  await addAgentNote(dir, "X".repeat(5000));
  const text = await readFile(pathModule.join(dir, "agent.md"), "utf8");
  assert.equal(Math.max(...(text.match(/X+/g) ?? [""]).map((run) => run.length)), 2000, "capped at 2000, not unbounded");

  // Log fields keep their 400 cap; redactSecrets alone has none.
  assert.equal(scrub("x".repeat(900)).length, 400);
  assert.equal(redactSecrets("x".repeat(900)).length, 900);
  assert.equal(redactSecrets("a xoxb-12345-abc b"), "a [redacted] b");
});
