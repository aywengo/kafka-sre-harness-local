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
  digestSourceHash,
  dismissFlag,
  listOpenFlags,
  listPendingProposals,
  memoryPaths,
  readDigests,
  scrub,
  writeDigest,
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
  assert.equal(created[0].target, "skills/rolling-update-check");
  const proposal = await readFile(path.join(dir, "proposals", `${flag.id}.md`), "utf8");
  assert.match(proposal, /Target: skills\/rolling-update-check/);
  assert.match(proposal, /Check Strimzi rolling update/);
  const shown = await showMemory(dir, 10);
  assert.match(shown, /## Flags/);
  assert.match(shown, /proposed skill/);
  assert.match(shown, /## Proposals/);

  // curate without a model writes placeholder steps, which are a draft: accepting one as it is is refused.
  assert.match(proposal, /^Status: DRAFT/m);
  await assert.rejects(() => acceptProposal(dir, flag.id, { repoRoot, now: NOW }), /still a draft/);
  const accepted = await acceptProposal(dir, flag.id, { repoRoot, now: NOW, force: true });
  assert.equal(accepted.target, "skills/rolling-update-check");
  await access(path.join(repoRoot, "skills", "rolling-update-check", "SKILL.md"));

  await appendFlag(dir, {
    kind: "skill",
    title: "kafka-sre",
    detail: "Must not overwrite the driver skill.",
  }, NOW);
  const protectedCreated = await curateFlags(dir, { now: NOW, noLlm: true });
  assert.equal(protectedCreated.length, 1);
  await assert.rejects(
    () => acceptProposal(dir, protectedCreated[0].id, { repoRoot, now: NOW, force: true }),
    /protected skill/,
  );

  await appendFlag(dir, {
    kind: "gap",
    title: "under-replication count",
    detail: "The report does not include broker under-replicated partition counts.",
  }, NOW);
  const gap = await curateFlags(dir, { now: NOW, noLlm: true });
  assert.equal(gap[0].target.startsWith("skills/"), true);

  await writeFile(path.join(dir, "proposals", "evil.md"), "Target: ../etc/passwd\n", "utf8");
  await assert.rejects(
    () => acceptProposal(dir, "evil", { repoRoot, now: NOW }),
    /Target under skills\/|invalid/,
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

// ---- the knowledge pipeline: what a flag becomes, and how it ends

function modelThatWrites(text) {
  return {
    baseUrl: "http://127.0.0.1:1",
    fetchImpl: async () => ({ ok: true, status: 200, async json() { return { choices: [{ message: { content: text } }] }; } }),
  };
}

async function factory() {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-knowledge-"));
  const repoRoot = await mkdtemp(path.join(tmpdir(), "kafka-sre-knowledge-repo-"));
  await mkdir(path.join(repoRoot, ".claude", "skills"), { recursive: true });
  await mkdir(path.join(repoRoot, ".pi", "skills"), { recursive: true });
  return { dir, repoRoot };
}

test("a proposal's front matter is valid YAML even when the title has a colon in it", async () => {
  const { dir } = await factory();
  // The dashboard's flag button titles every flag "Finding: <resource>".
  const flag = await appendFlag(dir, { kind: "gap", title: "Finding: stg-kraft-broker-0", detail: "Name the topic that fills the disk.", environment: "stg" }, NOW);
  await curateFlags(dir, { now: NOW, noLlm: true });
  const proposal = await readFile(path.join(dir, "proposals", `${flag.id}.md`), "utf8");
  const description = /^description: (.*)$/m.exec(proposal)[1];
  assert.equal(description.startsWith('"'), true, "a quoted string, so ': ' inside is fine");
  assert.equal(JSON.parse(description), "Finding: stg-kraft-broker-0");
  assert.equal(/^name: [a-z0-9-]+$/m.test(proposal), true);
  // Nothing in the front matter is an unquoted value with ": " in it.
  const front = proposal.split("---")[1].trim().split("\n");
  for (const line of front) {
    const value = line.slice(line.indexOf(":") + 1).trim();
    assert.equal(!/^["'|>]/.test(value) && /: /.test(value), false, line);
  }
  // A title with quotes and a backslash round-trips too.
  const tricky = await appendFlag(dir, { kind: "gap", title: 'say "hi" \\ there: ok', detail: "d" }, new Date(NOW.getTime() + 1000));
  await curateFlags(dir, { now: NOW, noLlm: true });
  const trickyProposal = await readFile(path.join(dir, "proposals", `${tricky.id}.md`), "utf8");
  assert.equal(JSON.parse(/^description: (.*)$/m.exec(trickyProposal)[1]), 'say "hi" \\ there: ok');
});

test("placeholder steps make a draft that cannot be accepted until someone writes the procedure", async () => {
  const { dir, repoRoot } = await factory();
  const flag = await appendFlag(dir, { kind: "gap", title: "disk alerts", detail: "Name the topic." }, NOW);
  await curateFlags(dir, { now: NOW, noLlm: true });
  const file = path.join(dir, "proposals", `${flag.id}.md`);
  const draft = await readFile(file, "utf8");
  assert.match(draft, /^Status: DRAFT\./m);

  await assert.rejects(() => acceptProposal(dir, flag.id, { repoRoot, now: NOW }), (error) => {
    assert.match(error.message, /still a draft/);
    assert.match(error.message, /--force/);
    return true;
  });
  await assert.rejects(() => access(path.join(repoRoot, "skills", "disk-alerts")), /ENOENT/, "nothing was written");

  // Writing the procedure and deleting the line makes it acceptable.
  const written = draft.replace(/^Status: DRAFT.*\n/m, "").replace(/## Steps[\s\S]*$/, "## Steps\n\n1. Read the topic sizes.\n2. Name the largest.\n");
  await writeFile(file, written, "utf8");
  const accepted = await acceptProposal(dir, flag.id, { repoRoot, now: NOW });
  assert.equal(accepted.target, "skills/disk-alerts");
  assert.equal((await readFile(path.join(repoRoot, "skills", "disk-alerts", "SKILL.md"), "utf8")).includes("Status: DRAFT"), false);
});

test("steps a model wrote are not a draft, and a model that was not reached is", async () => {
  const written = await factory();
  const flag = await appendFlag(written.dir, { kind: "gap", title: "model wrote it", detail: "d" }, NOW);
  await curateFlags(written.dir, { now: NOW, llm: modelThatWrites("1. Read the topic sizes.\n2. Name the largest.") });
  const fromModel = await readFile(path.join(written.dir, "proposals", `${flag.id}.md`), "utf8");
  assert.match(fromModel, /Read the topic sizes/);
  assert.equal(/^Status: DRAFT/m.test(fromModel), false, "real steps are not a draft");
  const accepted = await acceptProposal(written.dir, flag.id, { repoRoot: written.repoRoot, now: NOW });
  assert.equal(accepted.target, "skills/model-wrote-it", "and can be accepted as they are");

  const unreached = await factory();
  const other = await appendFlag(unreached.dir, { kind: "gap", title: "no model", detail: "d" }, NOW);
  await curateFlags(unreached.dir, { now: NOW, llm: { baseUrl: "" } });
  const placeholder = await readFile(path.join(unreached.dir, "proposals", `${other.id}.md`), "utf8");
  assert.match(placeholder, /^Status: DRAFT/m, "a model that was not reached leaves placeholders, so a draft");
  assert.match(placeholder, /Model was unused/);
});

test("dismissing closes a flag without a skill, moves its proposal aside, and cannot be undone by accident", async () => {
  const { dir, repoRoot } = await factory();
  const plain = await appendFlag(dir, { kind: "gap", title: "never curated", detail: "d" }, NOW);
  const proposed = await appendFlag(dir, { kind: "gap", title: "curated then dropped", detail: "d" }, new Date(NOW.getTime() + 1000));
  await curateFlags(dir, { now: NOW, noLlm: true });
  assert.equal((await listOpenFlags(dir)).length, 2);
  assert.equal((await listPendingProposals(dir)).length, 2);

  const closed = await dismissFlag(dir, proposed.id, { now: NOW });
  assert.equal(closed.status, "dismissed");
  assert.equal(closed.dismissedAt, NOW.toISOString());
  assert.deepEqual((await listOpenFlags(dir)).map((row) => row.id), [plain.id].filter((id) => id), "only the one that was never dismissed is left");
  // It was curated together with the other, so the other has a proposal as well; the dismissed one's is gone from the list.
  const pending = await listPendingProposals(dir);
  assert.equal(pending.some((row) => row.id === proposed.id), false);
  await access(path.join(dir, "proposals", "dismissed", `${proposed.id}.md`));
  await assert.rejects(() => access(path.join(dir, "proposals", `${proposed.id}.md`)), /ENOENT/);

  await assert.rejects(() => dismissFlag(dir, proposed.id, { now: NOW }), /already dismissed/);
  await assert.rejects(() => dismissFlag(dir, "no-such-flag", { now: NOW }), /No flag or proposal/);
  await assert.rejects(() => dismissFlag(dir, "../x", { now: NOW }), /invalid/);
  await assert.rejects(() => dismissFlag(dir, "", { now: NOW }), /needs a flag or proposal id/);
  // A dismissed proposal cannot be accepted; its file is no longer where accept looks.
  await assert.rejects(() => acceptProposal(dir, proposed.id, { repoRoot, now: NOW, force: true }), /ENOENT/);

  // A flag that became a skill cannot be dismissed.
  await acceptProposal(dir, plain.id, { repoRoot, now: NOW, force: true });
  await assert.rejects(() => dismissFlag(dir, plain.id, { now: NOW }), /already accepted/);

  // A proposal file with no flag behind it can still be put aside, by its name.
  await writeFile(path.join(dir, "proposals", "orphan.md"), "# orphan\n", "utf8");
  assert.equal((await dismissFlag(dir, "orphan", { now: NOW })).status, "dismissed");
  await access(path.join(dir, "proposals", "dismissed", "orphan.md"));
});

test("a note can be tagged with an environment, and only a plain name is accepted as one", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-notes-"));
  await addAgentNote(dir, "applies everywhere", NOW);
  await addAgentNote(dir, "about stg", NOW, { environment: "stg" });
  const text = await readFile(path.join(dir, "agent.md"), "utf8");
  assert.match(text, /## 2026-11-20T18:00:00\.000Z\n\napplies everywhere/);
  assert.match(text, /## 2026-11-20T18:00:00\.000Z \[stg\]\n\nabout stg/);
  // The name sits in a heading, so one that could end it and start another is refused.
  for (const environment of ["stg]\n## injected", "a b", "../x", "[x]", "x".repeat(65)]) {
    await assert.rejects(() => addAgentNote(dir, "x", NOW, { environment }), /environment is a name/, JSON.stringify(environment));
  }
  assert.equal((await readFile(path.join(dir, "agent.md"), "utf8")).includes("injected"), false);
});

test("curate handles at most the limit it is given, says which are drafts, and leaves the rest open", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-curate-limit-"));
  for (let i = 0; i < 5; i += 1) {
    await appendFlag(dir, { kind: "gap", title: `flag number ${i}`, detail: "d" }, new Date(NOW.getTime() + i * 1000));
  }
  const first = await curateFlags(dir, { now: NOW, noLlm: true, limit: 3 });
  assert.equal(first.length, 3);
  assert.deepEqual(first.map((item) => item.draft), [true, true, true], "no model, so placeholders, so drafts");
  assert.equal((await listOpenFlags(dir)).filter((flag) => flag.status === "open").length, 2, "two are still open");

  const second = await curateFlags(dir, { now: NOW, llm: modelThatWrites("1. Read the topic sizes."), limit: 3 });
  assert.equal(second.length, 2, "only what was left");
  assert.deepEqual(second.map((item) => item.draft), [false, false], "steps a model wrote are not drafts");
  assert.equal((await listOpenFlags(dir)).filter((flag) => flag.status === "open").length, 0);
  assert.deepEqual(await curateFlags(dir, { now: NOW, noLlm: true, limit: 3 }), [], "nothing left to do");
});

test("a digest's hash changes with what it was written from, and with nothing else", () => {
  const decision = { at: "2026-11-20T10:00:00.000Z", environment: "stg", title: "t", decision: "d", because: "b" };
  const note = { at: "2026-11-21T10:00:00.000Z", environment: "", text: "a note" };
  const base = digestSourceHash({ decisions: [decision], notes: [note] });
  assert.equal(base, digestSourceHash({ decisions: [{ ...decision }], notes: [{ ...note }] }), "the same records, the same hash");
  assert.match(base, /^[0-9a-f]{16}$/);
  assert.notEqual(base, digestSourceHash({ decisions: [decision], notes: [] }), "a note less");
  assert.notEqual(base, digestSourceHash({ decisions: [decision], notes: [note, { ...note, at: "2026-11-22T10:00:00.000Z", text: "another" }] }), "a note more");
  assert.notEqual(base, digestSourceHash({ decisions: [decision], notes: [{ ...note, text: "a note, edited" }] }), "a note changed");
  assert.notEqual(base, digestSourceHash({ decisions: [{ ...decision, decision: "other" }], notes: [note] }), "a decision changed");
  assert.notEqual(base, digestSourceHash({ decisions: [{ ...decision, environment: "prod" }], notes: [note] }), "scoped to another environment");
  assert.equal(digestSourceHash({}), digestSourceHash({ decisions: [], notes: [] }));
});

test("a digest is stored per environment, scrubbed and bounded, and replaced when written again", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-digest-"));
  assert.deepEqual(await readDigests(dir), {}, "none yet");
  const first = await writeDigest(dir, "stg", { text: "  Stg connectors are read-only. The token is xoxb-1234567890-abcdef.  ", sourceHash: "aaaa", model: "m1", now: NOW });
  assert.deepEqual([first.at, first.sourceHash, first.model], [NOW.toISOString(), "aaaa", "m1"]);
  assert.equal(first.text.includes("xoxb-"), false, "scrubbed like any note");
  assert.equal(first.text.startsWith("Stg connectors"), true, "trimmed");
  await writeDigest(dir, "prod", { text: "Prod is read-only.", sourceHash: "bbbb", now: NOW });
  assert.deepEqual(Object.keys(await readDigests(dir)).sort(), ["prod", "stg"]);
  await writeDigest(dir, "stg", { text: "Newer.", sourceHash: "cccc", now: new Date(NOW.getTime() + 1000) });
  const all = await readDigests(dir);
  assert.deepEqual([all.stg.text, all.stg.sourceHash, all.prod.text], ["Newer.", "cccc", "Prod is read-only."], "one brief per environment, replaced");
  assert.equal((await writeDigest(dir, "x", { text: "y".repeat(5000), sourceHash: "d" })).text.length, 1500, "bounded");
  await assert.rejects(() => writeDigest(dir, "stg", { text: "   ", sourceHash: "e" }), /needs text/);
  await assert.rejects(() => writeDigest(dir, "", { text: "t", sourceHash: "e" }), /one environment/);
  await writeFile(path.join(dir, "digests.json"), "not json", "utf8");
  assert.deepEqual(await readDigests(dir), {}, "a damaged file is no digests, not a crash");
});

test("a proposal written before skills were shared is accepted into skills/, and nothing outside it is", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-legacy-"));
  const repoRoot = dir;
  const memory = path.join(dir, "memory");
  await mkdir(path.join(memory, "proposals"), { recursive: true });
  const body = (target) => `Target: ${target}\n\n---\nname: x\ndescription: "when to use x"\n---\n\n## Steps\n\n1. Look.\n`;
  for (const [id, target] of [["old-claude", ".claude/skills/from-claude"], ["old-pi", ".pi/skills/from-pi"], ["new", "skills/from-new"]]) {
    await writeFile(path.join(memory, "proposals", `${id}.md`), body(target), "utf8");
    const accepted = await acceptProposal(memory, id, { repoRoot, now: NOW });
    assert.equal(accepted.target, `skills/${target.split("/").pop()}`);
    await access(path.join(repoRoot, "skills", target.split("/").pop(), "SKILL.md"));
  }
  for (const target of ["skills/../escape", "skills/a/b", ".claude/skills/../x", "other/skills/x"]) {
    await writeFile(path.join(memory, "proposals", "bad.md"), body(target), "utf8");
    await assert.rejects(() => acceptProposal(memory, "bad", { repoRoot, now: NOW }), /Target|invalid|outside/, target);
  }
  await assert.rejects(() => access(path.join(repoRoot, "escape")), /ENOENT/);
});
