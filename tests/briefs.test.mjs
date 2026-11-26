import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdir, mkdtemp, readFile, readdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { briefFileName, briefMarkdown, environmentBriefDoc, exportBrief, exportJournalBrief, JOURNAL_BRIEF_NAME, stamp, stateBriefDoc } from "../src/briefs.mjs";
import { writeDigest } from "../src/memory.mjs";
import { writeStateBrief } from "../src/state-brief.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const AT = "2026-11-26T09:49:16.123Z";

test("a briefing's file is named by when it was written, in UTC, first, and in characters a file name can hold", () => {
  assert.equal(stamp(AT), "2026-11-26T09-49-16-123Z");
  assert.equal(briefFileName({ kind: "state", at: AT }), "2026-11-26T09-49-16-123Z-state.md");
  assert.equal(briefFileName({ kind: "environment", scope: "stg", at: AT }), "2026-11-26T09-49-16-123Z-env-stg.md");
  // An environment name cannot reach out of the folder, whatever it holds.
  for (const scope of ["../../etc/passwd", "a b/c", "x\u0000y", "", "///"]) {
    const name = briefFileName({ kind: "environment", scope, at: AT });
    assert.equal(/[\/\\\0 ]/.test(name), false, JSON.stringify(scope));
    assert.match(name, /^2026-11-26T09-49-16-123Z-env-[A-Za-z0-9._-]+\.md$/);
  }
  const sorted = [briefFileName({ kind: "state", at: "2026-11-26T10:00:00.000Z" }), briefFileName({ kind: "state", at: AT }), briefFileName({ kind: "environment", scope: "a", at: "2026-11-25T23:59:59.999Z" })].sort();
  assert.deepEqual(sorted.map((name) => name.slice(0, 10)), ["2026-11-25", "2026-11-26", "2026-11-26"], "a listing sorts by time");
});

test("the Markdown is the heading, the text, and a line saying a model wrote it", () => {
  assert.equal(briefMarkdown({ title: "T", text: "  body  ", meta: "from a model" }), "# T\n\nbody\n\n*from a model*\n");
  assert.equal(briefMarkdown({ title: "T", text: "body", level: 2 }), "## T\n\nbody\n");
  const state = stateBriefDoc({ text: "x", at: AT, model: "m1" });
  assert.deepEqual([state.title, state.meta], ["State briefing", "Written by a model (m1) on 2026-11-26T10:49:16.123+01:00 Europe/Warsaw from the environment checks. The checks are the facts."]);
  const env = environmentBriefDoc({ environment: "stg", text: "x", at: AT });
  assert.deepEqual([env.title, env.meta], ["Brief: stg", "Written by a model on 2026-11-26T10:49:16.123+01:00 Europe/Warsaw from what is recorded for stg. Check it against the records."]);
});

test("a briefing is kept once, in outbox/briefs, and never overwritten", async () => {
  const outbox = await mkdtemp(path.join(tmpdir(), "kafka-sre-briefs-"));
  const first = await exportBrief(outbox, { kind: "state", at: AT, text: "stg needs a look.", model: "m1" });
  assert.equal(first.written, true);
  assert.equal(first.file, path.join(outbox, "briefs", "2026-11-26T09-49-16-123Z-state.md"));
  assert.match(await readFile(first.file, "utf8"), /^# State briefing\n\nstg needs a look\.\n\n\*Written by a model \(m1\)/);

  // The same briefing again is the same name: it is left as it is.
  await writeFile(first.file, "edited by a person\n", "utf8");
  const again = await exportBrief(outbox, { kind: "state", at: AT, text: "stg needs a look.", model: "m1" });
  assert.deepEqual([again.written, again.reason], [false, "Already exported."]);
  assert.equal(await readFile(first.file, "utf8"), "edited by a person\n");

  // A later one, and another kind, are separate files.
  await exportBrief(outbox, { kind: "state", at: "2026-11-26T11:00:00.000Z", text: "later" });
  await exportBrief(outbox, { kind: "environment", scope: "stg", at: AT, text: "what is recorded" });
  assert.equal((await readdir(path.join(outbox, "briefs"))).length, 3);

  // Nothing to keep, or nowhere to keep it, is said and is not an error.
  assert.equal((await exportBrief(outbox, { kind: "state", at: AT, text: "   " })).written, false);
  assert.match((await exportBrief("", { kind: "state", at: AT, text: "x" })).reason, /no outbox/);
});

test("briefs export keeps what is already kept, once, and says what it did", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-briefs-cli-"));
  const memory = path.join(dir, "memory");
  const stateDir = path.join(dir, ".state");
  const outbox = path.join(dir, "outbox");
  await mkdir(memory, { recursive: true });
  const run = () => spawnSync(process.execPath, ["src/cli.mjs", "briefs", "export", "--outbox", outbox, "--state", path.join(stateDir, "schedules.json"), "--memory", memory], { cwd: root, encoding: "utf8" });

  const none = run();
  assert.equal(none.status, 0);
  assert.equal(none.stdout, "(no briefings are kept)\n");

  await writeStateBrief(path.join(stateDir, "state-brief.json"), { text: "stg needs a look.", fingerprint: "abcd", model: "m1", now: new Date(AT) });
  await writeDigest(memory, "stg", { text: "Stg connectors are read-only.", sourceHash: "h", model: "m1", now: new Date("2026-11-25T08:00:00.000Z") });
  await writeDigest(memory, "prod", { text: "Prod changes on Tuesdays.", sourceHash: "h", model: "m1", now: new Date("2026-11-25T09:00:00.000Z") });

  const first = run();
  assert.equal(first.status, 0, first.stderr);
  assert.equal((first.stdout.match(/^exported  /gm) ?? []).length, 3);
  assert.deepEqual((await readdir(path.join(outbox, "briefs"))).sort(), [
    "2026-11-25T08-00-00-000Z-env-stg.md",
    "2026-11-25T09-00-00-000Z-env-prod.md",
    "2026-11-26T09-49-16-123Z-state.md",
  ]);

  const second = run();
  assert.equal((second.stdout.match(/^already there  /gm) ?? []).length, 3, "the second run adds nothing");
  assert.equal((await readdir(path.join(outbox, "briefs"))).length, 3);
  assert.match(spawnSync(process.execPath, ["src/cli.mjs", "briefs", "nope"], { cwd: root, encoding: "utf8" }).stderr, /takes one subcommand: export/);
});

test("a briefing written by itself is kept in the journal, in the folder of its Warsaw day, and never overwritten", async () => {
  const outbox = await mkdtemp(path.join(tmpdir(), "kafka-sre-jbrief-"));
  const first = await exportJournalBrief(outbox, { at: "2026-11-26T09:49:16.123Z", text: "stg needs a look.", model: "m1", every: "15m" });
  assert.equal(first.written, true);
  assert.equal(first.file, path.join(outbox, "journal", "2026-11-26", "briefs", "2026-11-26T09-49-16-123Z-state.md"));
  assert.equal(JOURNAL_BRIEF_NAME.test("2026-11-26T09-49-16-123Z-state.md"), true);
  assert.equal(await readFile(first.file, "utf8"), "# State briefing\n\nstg needs a look.\n\n*Written by a model (m1), automatically (every 15 min), on 2026-11-26T10:49:16.123+01:00 Europe/Warsaw from the environment checks. The checks are the facts.*\n");

  // 23:30 UTC on the 25th is half past midnight on the 26th in Warsaw: the 26th's folder.
  const late = await exportJournalBrief(outbox, { at: "2026-11-25T23:30:00.000Z", text: "late." });
  assert.equal(path.basename(path.dirname(path.dirname(late.file))), "2026-11-26");
  assert.match(await readFile(late.file, "utf8"), /\*Written by a model, automatically, on 2026-11-26T00:30:00\.000\+01:00 Europe\/Warsaw/, "no model name and no interval: nothing is made up");

  // The same moment is the same file: left alone. Nothing to keep, or nowhere, is said.
  await writeFile(first.file, "edited\n", "utf8");
  assert.deepEqual([(await exportJournalBrief(outbox, { at: "2026-11-26T09:49:16.123Z", text: "x" })).written, await readFile(first.file, "utf8")], [false, "edited\n"]);
  assert.equal((await exportJournalBrief(outbox, { at: AT, text: "  " })).written, false);
  assert.match((await exportJournalBrief("", { at: AT, text: "x" })).reason, /no outbox/);
  assert.deepEqual((await readdir(path.join(outbox, "journal", "2026-11-26", "briefs"))).sort(), ["2026-11-25T23-30-00-000Z-state.md", "2026-11-26T09-49-16-123Z-state.md"]);
  assert.equal(JOURNAL_BRIEF_NAME.test("2026-11-26T09-49-16-123Z-env-stg.md"), false, "an environment's brief is not one of these");
});

test("the Markdown of a briefing makes each line a paragraph, in a file and in the journal", async () => {
  assert.equal(briefMarkdown({ title: "T", text: "one\ntwo\n\nthree", meta: "m" }), "# T\n\none\n\ntwo\n\nthree\n\n*m*\n");
  const outbox = await mkdtemp(path.join(tmpdir(), "kafka-sre-briefs-lines-"));
  const kept = await exportBrief(outbox, { kind: "state", at: AT, text: "Stg needs a look first.\nProd is healthy.", model: "m1" });
  assert.match(await readFile(kept.file, "utf8"), /^# State briefing\n\nStg needs a look first\.\n\nProd is healthy\.\n\n\*Written by a model/);
  const auto = await exportJournalBrief(outbox, { at: AT, text: "Stg needs a look first.\nProd is healthy.", model: "m1", every: "5m" });
  assert.match(await readFile(auto.file, "utf8"), /^# State briefing\n\nStg needs a look first\.\n\nProd is healthy\.\n\n\*Written by a model/);
});
