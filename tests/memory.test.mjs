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
