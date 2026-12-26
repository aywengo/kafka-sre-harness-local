import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdir, mkdtemp, readFile, readdir, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { createHash } from "node:crypto";
import { CLUSTER_UNREAD_LINE, INCOMPLETE_READ_LINE } from "../src/findings.mjs";
import { readFindingsFile } from "../src/journal.mjs";
import { allPacket, collectEnvironmentDay, collectGlobalDay, environmentPacket, fingerprint, isEmptyDay, JOURNAL_FORMAT, JOURNAL_ALL_PROMPT, JOURNAL_ENVIRONMENT_PROMPT, loadJournalConfig, normalizeJournalConfig, renderAllDay, renderEnvironmentDay, writeJournalDay } from "../src/journal.mjs";
import { addAgentNote, appendAck, appendAction, appendDecision, noteId, parseAgentNotes, readActionsSince } from "../src/memory.mjs";
import { FRIENDLY_STYLE } from "../src/style.mjs";
import { dayBounds, isDay, shiftDay, warsawDay } from "../src/time.mjs";
import { measuredParts } from "../src/triage.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const DAY = "2026-11-26";
const at = (hhmm, day = DAY) => new Date(`${day}T${hhmm}:00.000Z`); // UTC; Warsaw is an hour ahead in November

const pod = (name) => `Pod ${name} phase Running, not ready: kafka CrashLoopBackOff restarts 4`;
const A = pod("broker-0");
const B = pod("broker-1");
const C = pod("broker-2");
const D = pod("broker-3");

test("a day is the harness's own, Europe/Warsaw, midnight to midnight, 23 or 25 hours when the clocks change", () => {
  assert.equal(isDay("2026-11-26"), true);
  for (const bad of ["2026-13-01", "2026-02-30", "26-11-26", "yesterday", "", undefined]) assert.equal(isDay(bad), false, String(bad));
  assert.equal(warsawDay(new Date("2026-11-25T22:30:00Z")), "2026-11-25", "23:30 in Warsaw is still the 25th");
  assert.equal(warsawDay(new Date("2026-11-25T23:30:00Z")), "2026-11-26", "00:30 in Warsaw is the 26th");
  assert.equal(shiftDay("2026-11-30", 1), "2026-12-01");
  assert.equal(shiftDay("2027-01-01", -1), "2026-12-31");
  assert.throws(() => shiftDay("nope", 1), /is not a day/);
  const hours = (day) => { const { start, end } = dayBounds(day); return (end - start) / 3_600_000; };
  assert.equal(hours("2026-11-26"), 24);
  assert.equal(hours("2026-03-29"), 23, "the clocks go forward");
  assert.equal(hours("2026-10-25"), 25, "and back");
  assert.equal(dayBounds("2026-11-26").start.toISOString(), "2026-11-25T23:00:00.000Z");
  assert.equal(dayBounds("2026-07-01").start.toISOString(), "2026-06-30T22:00:00.000Z", "two hours ahead in summer");
});

test("the journal's config is optional, off with enabled false, and says what is wrong", async () => {
  assert.deepEqual(normalizeJournalConfig({}), { llm: false, at: "23:30" });
  assert.deepEqual(normalizeJournalConfig({ llm: true, at: "22:00" }), { llm: true, at: "22:00" });
  assert.equal(normalizeJournalConfig({ enabled: false }), null);
  assert.throws(() => normalizeJournalConfig([]), /must be an object/);
  assert.throws(() => normalizeJournalConfig({ llm: "yes" }), /"llm" must be true or false/);
  for (const bad of ["24:00", "9:30", "23:60", "late"]) assert.throws(() => normalizeJournalConfig({ at: bad }), /"at" is a time of day/, bad);
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-journalcfg-"));
  assert.equal(await loadJournalConfig(path.join(dir, "none.json")), null);
  await writeFile(path.join(dir, "j.json"), "{ nope", "utf8");
  await assert.rejects(() => loadJournalConfig(path.join(dir, "j.json")), /is not valid JSON/);
});

// A day on stg, built from what the harness records: a check just before it, checks through it,
// one that could not read the cluster, a narrower loop that saw some of the same things, and what
// people did: an acknowledgement and its lifting, notes, a decision.
async function stgDay() {
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-journalday-"));
  const outbox = path.join(memory, "outbox");
  await mkdir(outbox, { recursive: true });
  const reports = new Map();
  let n = 0;
  const check = async (when, findings, extra = {}) => {
    n += 1;
    const ref = path.join(outbox, `stg-${n}.md`);
    await writeFile(ref, `## Findings\n\n${findings.length ? findings.map((line) => `- ${line}`).join("\n") : "- No failing condition was present in the collected facts."}\n\n## Not checked\n`, "utf8");
    reports.set(ref, findings);
    await appendAction(memory, { kind: "tick", environment: "stg", ok: extra.ok !== false, summary: extra.summary ?? `strimzi-health live findings ${findings.length}`, ref: extra.ok === false ? "" : ref, schedule: extra.schedule ?? "stg-health", check: extra.check ?? "health" }, when);
  };
  await check(at("22:50", "2026-11-25"), [A, B]);                         // the night before: A and B are open
  await check(at("07:00"), [A, B, C]);                                     // 08:00 local: C comes up
  await check(at("09:00"), [A, C]);                                        // 10:00: B clears
  await check(at("11:00"), [], { ok: false, summary: "stg is unreachable: refused" }); // 12:00: unreadable
  await check(at("13:00"), [A, C, D]);                                     // 14:00: D comes up
  await check(at("08:00"), [C], { schedule: "stg-connectors", check: "connectors" });          // 09:00: the narrower loop sees C again
  await check(at("13:05"), [C, D], { schedule: "stg-connectors", check: "connectors" });       // 14:05: and D, which health already reported
  await appendAction(memory, { kind: "alert", environment: "stg", summary: "stg-health: 1 new-findings -> slack", schedule: "stg-health" }, at("13:00"));
  await appendAck(memory, { environment: "stg", key: "Pod|crashloopbackoff", label: "pod(s) not ready: CrashLoopBackOff", reason: "owned by the data team", by: "rome", days: 3 }, at("08:30"));
  await appendAck(memory, { environment: "stg", key: "Pod|crashloopbackoff", action: "unack", by: "rome" }, at("15:00"));
  await appendAck(memory, { environment: "prod", key: "x", label: "prod thing", reason: "other environment" }, at("08:30"));
  await appendAck(memory, { environment: "stg", key: "y", label: "tomorrow", reason: "next day" }, at("08:30", "2026-11-27"));
  await addAgentNote(memory, "Broker 2 is replaced by the platform team today.", at("10:00"), { environment: "stg" });
  await addAgentNote(memory, "A note about the day before.", at("10:00", "2026-11-25"), { environment: "stg" });
  await addAgentNote(memory, "Read the deepest cause first.", at("12:00"));
  await appendDecision(memory, { topic: "infra", title: "stg stays read-only", decision: "Do not restart stg brokers.", because: "Fixed upstream.", environment: "stg" }, at("09:30"));
  const readFindings = async (ref) => reports.get(ref) ?? null;
  return { memory, outbox, readFindings };
}

async function collect(setup, extra = {}) {
  const { memory, readFindings } = setup;
  const { readJournal, memoryPaths, readAgent } = await import("../src/memory.mjs");
  const paths = memoryPaths(memory);
  return collectEnvironmentDay({
    environment: "stg", day: DAY, readFindings,
    actions: await readActionsSince(memory, "2026-11-23T00:00:00.000Z"),
    acks: await readJournal(paths.acks), notes: parseAgentNotes(await readAgent(paths.agent)), decisions: await readJournal(paths.decisions),
    ...extra,
  });
}

test("the day's facts: what came up, what cleared, who acknowledged what, what was noted, and what was still open", async () => {
  const facts = await collect(await stgDay());

  // New: C at 08:00 local; D at 14:00 (the narrower loop saw D five minutes later: one event). The check before the day gave the baseline.
  assert.deepEqual(facts.newFindings.map((row) => [row.at, row.line]), [[at("07:00").toISOString(), C], [at("13:00").toISOString(), D]]);
  assert.deepEqual(facts.resolved.map((row) => [row.at, row.line]), [[at("09:00").toISOString(), B]]);

  assert.deepEqual(facts.acks.map((row) => [row.action, row.label, row.reason, row.by]), [
    ["ack", "pod(s) not ready: CrashLoopBackOff", "owned by the data team", "rome"],
    ["unack", "Pod|crashloopbackoff", "", "rome"],
  ], "this environment's, on this day only");
  assert.deepEqual(facts.notes.map((row) => row.text), ["Broker 2 is replaced by the platform team today."], "scoped to it, and today's");
  assert.deepEqual(facts.decisions.map((row) => row.title), ["stg stays read-only"]);

  // Open at the end: what the last good check of each loop saw, once. A, C and D fail the same way.
  assert.equal(facts.open.count, 3);
  assert.deepEqual(facts.open.groups.map((group) => [group.count, group.kind, group.names]), [[3, "Pod", ["broker-0", "broker-2", "broker-3"]]]);

  assert.equal(facts.checks.total, 6, "four of health and two of connectors; the one before midnight is only what the day is compared with");
  assert.deepEqual(facts.checks.unread.map((row) => [row.at, row.summary]), [[at("11:00").toISOString(), "stg is unreachable: refused"]]);
  assert.deepEqual(facts.checks.alerts.map((row) => row.summary), ["stg-health: 1 new-findings -> slack"]);

  // What is for every environment is not in this one's, and is collected on its own.
  const setup = await stgDay();
  const global = collectGlobalDay({ day: DAY, notes: parseAgentNotes(await readFile(path.join(setup.memory, "agent.md"), "utf8")), decisions: [] });
  assert.deepEqual(global.notes.map((row) => row.text), ["Read the deepest cause first."]);
});

test("a check that could not finish still records the findings it confirmed, and leaves the ones it did not re-check open", async () => {
  const disk = "Disk demo-broker-0 (data-0) 12.0% free, 96.0 of 800.0 GiB, below the 20% minimum";
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-journalpartial-"));
  const outbox = path.join(memory, "outbox");
  await mkdir(outbox, { recursive: true });
  const write = async (name, lines) => {
    const ref = path.join(outbox, name);
    await writeFile(ref, `## Findings\n\n${lines.map((line) => `- ${line}`).join("\n")}\n`, "utf8");
    return ref;
  };
  const partial = await write("partial.md", [disk, INCOMPLETE_READ_LINE]);
  await appendAction(memory, { kind: "tick", environment: "stg", ok: false, summary: "strimzi-health unread findings 1", ref: partial, schedule: "stg-health", check: "health" }, at("09:00"));
  const alone = await collectEnvironmentDay({
    environment: "stg", day: DAY, readFindings: readFindingsFile,
    actions: await readActionsSince(memory, "2026-11-23T00:00:00.000Z"),
  });
  assert.deepEqual(alone.newFindings.map((row) => row.line), [disk]);
  assert.deepEqual(alone.resolved, []);
  assert.equal(alone.open.count, 1);
  assert.equal(alone.newFindings.some((row) => row.line === INCOMPLETE_READ_LINE), false);

  const fresh = await mkdtemp(path.join(tmpdir(), "kafka-sre-journalpartial-"));
  const box = path.join(fresh, "outbox");
  await mkdir(box, { recursive: true });
  const copy = async (name, lines) => {
    const ref = path.join(box, name);
    await writeFile(ref, `## Findings\n\n${lines.map((line) => `- ${line}`).join("\n")}\n`, "utf8");
    return ref;
  };
  await appendAction(fresh, { kind: "tick", environment: "stg", ok: true, summary: "strimzi-health live findings 2", ref: await copy("prior.md", [A, B]), schedule: "stg-health", check: "health" }, at("22:50", "2026-11-25"));
  await appendAction(fresh, { kind: "tick", environment: "stg", ok: false, summary: "strimzi-health unread findings 1", ref: await copy("partial.md", [disk, INCOMPLETE_READ_LINE]), schedule: "stg-health", check: "health" }, at("09:00"));
  await appendAction(fresh, { kind: "tick", environment: "stg", ok: false, summary: "strimzi-health unread findings 0", ref: await copy("missed.md", [CLUSTER_UNREAD_LINE]), schedule: "stg-health", check: "health" }, at("11:00"));
  const facts = await collectEnvironmentDay({
    environment: "stg", day: DAY, readFindings: readFindingsFile,
    actions: await readActionsSince(fresh, "2026-11-23T00:00:00.000Z"),
  });
  assert.deepEqual(facts.newFindings.map((row) => row.line), [disk]);
  assert.deepEqual(facts.resolved, []);
  assert.equal(facts.open.count, 3);
  assert.deepEqual(facts.checks.unread.map((row) => row.at), [at("09:00").toISOString(), at("11:00").toISOString()]);
  assert.equal(facts.newFindings.some((row) => row.line === INCOMPLETE_READ_LINE || row.line === CLUSTER_UNREAD_LINE), false);
});

test("a check that read the cluster does not close a finding its disk read did not measure", async () => {
  const disk = "Disk demo-broker-0 (data-0) 12.0% free, 96.0 of 800.0 GiB, below the 20% minimum";
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-journaldisk-"));
  const outbox = path.join(memory, "outbox");
  await mkdir(outbox, { recursive: true });
  const write = async (name, lines) => {
    const ref = path.join(outbox, name);
    const body = lines.length ? lines.map((line) => `- ${line}`).join("\n") : "- No failing condition was present in the collected facts.";
    await writeFile(ref, `## Findings\n\n${body}\n`, "utf8");
    return ref;
  };
  const collectors = ["harness:collector/kafka", "harness:collector/pods", "harness:collector/events", "harness:collector/connect", "harness:collector/disk"];
  await appendAction(memory, {
    kind: "tick", environment: "stg", ok: true, summary: "strimzi-health live findings 2",
    ref: await write("prior.md", [A, disk]), schedule: "stg-health", check: "health",
    measured: measuredParts({ collectors, diskReads: { succeeded: 1, failed: 0 } }),
  }, at("07:00"));
  // The disk collector is still named, but the read was partial, so it was not measured.
  // The pod was read and is gone. The disk line stays open.
  const failed = { collectors, diskReads: { succeeded: 0, failed: 1 } };
  const partial = { collectors, diskReads: { succeeded: 0, failed: 0, partial: 1 } };
  assert.deepEqual(measuredParts(failed), ["kafka", "pods", "events", "connect"]);
  assert.deepEqual(measuredParts(partial), ["kafka", "pods", "events", "connect"]);
  await appendAction(memory, {
    kind: "tick", environment: "stg", ok: true, summary: "strimzi-health live findings 0",
    ref: await write("next.md", []), schedule: "stg-health", check: "health",
    measured: measuredParts(partial),
  }, at("09:00"));
  const facts = await collectEnvironmentDay({
    environment: "stg", day: DAY, readFindings: readFindingsFile,
    actions: await readActionsSince(memory, "2026-11-23T00:00:00.000Z"),
  });
  assert.deepEqual(facts.newFindings.map((row) => [row.at, row.line]), [[at("07:00").toISOString(), A], [at("07:00").toISOString(), disk]]);
  assert.deepEqual(facts.resolved.map((row) => row.line), [A]);
  assert.equal(facts.open.count, 1);
  assert.deepEqual(facts.open.groups.map((group) => group.kind), ["Disk"]);
});

test("a next-day disk measurement closes that warning when the other reads failed", async () => {
  const { findingsLines } = await import("../src/findings.mjs");
  const disk = "Disk demo-broker-0 (data-0) 10.0% free, 80.0 of 800.0 GiB, below the 20% minimum";
  const warning = "Warning BackOff on demo-broker-0: Back-off restarting failed container";
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-journalrecover-"));
  const outbox = path.join(memory, "outbox");
  await mkdir(outbox, { recursive: true });
  const write = async (name, lines) => {
    const ref = path.join(outbox, name);
    const body = lines.length ? lines.map((line) => `- ${line}`).join("\n") : "- No failing condition was present in the collected facts.";
    await writeFile(ref, `## Findings\n\n${body}\n`, "utf8");
    return ref;
  };
  const collectors = ["harness:collector/kafka", "harness:collector/pods", "harness:collector/events", "harness:collector/connect", "harness:collector/disk"];
  await appendAction(memory, {
    kind: "tick", environment: "stg", ok: true, summary: "strimzi-health live findings 2",
    ref: await write("prior.md", [disk, warning]), schedule: "stg-health", check: "health",
    measured: measuredParts({ collectors, diskReads: { succeeded: 1, failed: 0 } }),
  }, at("22:00"));
  // Free space is back to 60 percent, so the disk line is gone. The other
  // collectors failed, and only the disk read is a measurement.
  const recovered = {
    findings: [],
    reads: { succeeded: 0, failed: 3 },
    diskReads: { succeeded: 1, failed: 0 },
    coverage: { requested: 3, usable: 0 },
    clusterRead: "unread",
    collectors: ["harness:collector/disk"],
  };
  assert.deepEqual(findingsLines(recovered), [INCOMPLETE_READ_LINE]);
  assert.deepEqual(measuredParts(recovered), ["disk"]);
  await appendAction(memory, {
    kind: "tick", environment: "stg", ok: false, summary: "strimzi-health unread findings 0",
    ref: await write("next.md", findingsLines(recovered)), schedule: "stg-health", check: "health",
    measured: measuredParts(recovered),
  }, at("08:00", "2026-11-27"));
  const actions = await readActionsSince(memory, "2026-11-23T00:00:00.000Z");
  const next = await collectEnvironmentDay({ environment: "stg", day: "2026-11-27", readFindings: readFindingsFile, actions });
  assert.deepEqual(next.resolved.map((row) => row.line), [disk]);
  assert.deepEqual(next.newFindings, []);
  assert.equal(next.open.count, 1);
  assert.deepEqual(next.open.groups.map((group) => group.kind), ["Warning"]);
  assert.equal(next.newFindings.some((row) => row.line === INCOMPLETE_READ_LINE || row.line === CLUSTER_UNREAD_LINE), false);
});

test("a finding added by a partial check is still open the next day when nothing was read again", async () => {
  const disk = "Disk demo-broker-0 (data-0) 12.0% free, 96.0 of 800.0 GiB, below the 20% minimum";
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-journalcarry-"));
  const outbox = path.join(memory, "outbox");
  await mkdir(outbox, { recursive: true });
  const write = async (name, lines) => {
    const ref = path.join(outbox, name);
    await writeFile(ref, `## Findings\n\n${lines.map((line) => `- ${line}`).join("\n")}\n`, "utf8");
    return ref;
  };
  await appendAction(memory, {
    kind: "tick", environment: "stg", ok: true, summary: "strimzi-health live findings 1",
    ref: await write("open.md", [A]), schedule: "stg-health", check: "health",
  }, at("07:00"));
  await appendAction(memory, {
    kind: "tick", environment: "stg", ok: false, summary: "strimzi-health unread findings 1",
    ref: await write("partial.md", [disk, INCOMPLETE_READ_LINE]), schedule: "stg-health", check: "health",
  }, at("09:00"));
  const actions = await readActionsSince(memory, "2026-11-23T00:00:00.000Z");
  const day = await collectEnvironmentDay({ environment: "stg", day: DAY, readFindings: readFindingsFile, actions });
  assert.equal(day.open.count, 2);
  assert.deepEqual(day.resolved, []);
  const next = await collectEnvironmentDay({ environment: "stg", day: "2026-11-27", readFindings: readFindingsFile, actions });
  assert.equal(next.checks.total, 0);
  assert.deepEqual(next.newFindings, []);
  assert.deepEqual(next.resolved, []);
  assert.equal(next.open.count, 2);
  assert.deepEqual(next.open.groups.map((group) => group.kind).sort(), ["Disk", "Pod"]);
});

test("a finding that cleared and came back is two events, and a quiet day is said to be quiet", async () => {
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-journalflap-"));
  const sets = [[A], [], [A]];
  const refs = [];
  for (const [i, findings] of sets.entries()) {
    const ref = `ref-${i}`;
    refs.push([ref, findings]);
    await appendAction(memory, { kind: "tick", environment: "stg", ok: true, summary: "x", ref, schedule: "stg-health", check: "health" }, at(`0${6 + i}:00`));
  }
  const map = new Map(refs);
  const facts = await collectEnvironmentDay({ environment: "stg", day: DAY, readFindings: async (ref) => map.get(ref) ?? null, actions: await readActionsSince(memory, "2026-11-23T00:00:00.000Z") });
  assert.deepEqual(facts.newFindings.map((row) => row.at), [at("06:00").toISOString(), at("08:00").toISOString()], "up, down, up again");
  assert.deepEqual(facts.resolved.map((row) => row.at), [at("07:00").toISOString()]);

  // No checks at all: nothing new, nothing resolved, and the file says there were no checks.
  const quiet = await collectEnvironmentDay({ environment: "stg", day: "2026-11-20", readFindings: async () => [], actions: [] });
  assert.equal(quiet.checks.total, 0);
  assert.match(renderEnvironmentDay(quiet), /- No checks were recorded\./);
  assert.equal(isEmptyDay({ environments: [quiet], global: { notes: [], decisions: [] } }), true);
  assert.equal(isEmptyDay({ environments: [quiet], global: { notes: [{ at: "x", text: "y" }], decisions: [] } }), false);
});

test("the file for an environment lists what happened under the headings asked for, with local times", async () => {
  const facts = await collect(await stgDay());
  const text = renderEnvironmentDay(facts);
  assert.match(text, /^# stg: 2026-11-26\n/);
  assert.match(text, /## New findings \(2\)\n\n- 08:00 Pod broker-2 phase Running[^\n]*\n- 14:00 Pod broker-3/);
  assert.match(text, /## Resolved findings \(1\)\n\n- 10:00 Pod broker-1/);
  assert.match(text, /## Acknowledgements \(2\)\n\n- 09:30 Acknowledged pod\(s\) not ready: CrashLoopBackOff: owned by the data team \(by rome\), until 2026-11-29\.\n- 16:00 Lifted the acknowledgement of Pod\|crashloopbackoff \(by rome\)\./);
  assert.match(text, /## Notes \(1\)\n\n- 11:00 Added: Broker 2 is replaced by the platform team today\.\n- 2 notes open at the end of the day\./);
  assert.match(text, /## Decisions \(1\)\n\n- 10:30 stg stays read-only: Do not restart stg brokers\. Because Fixed upstream\./);
  assert.match(text, /## Open at the end of the day\n\n- 3 x Pod: [^\n]*\(broker-0, broker-2, broker-3\)/);
  assert.match(text, /## Checks\n\n- 6 checks recorded, 1 could not read the cluster \(at 12:00\)\.\n- 14:00 Alert: stg-health: 1 new-findings -> slack/);
  assert.equal(text.includes("## Summary"), false, "no model, no summary");
  assert.match(text, /<!-- journal facts=[0-9a-f]{16} summary=none -->\n$/);

  const withSummary = renderEnvironmentDay(facts, { text: "A busy morning on stg.", model: "m1" });
  assert.match(withSummary, /## Summary\n\nA busy morning on stg\.\n\n\*Written by a model \(m1\) from the record below\. The record is the facts\.\*\n\n## New findings/);
  assert.match(withSummary, /summary=model -->\n$/);

  // An empty heading says so, rather than vanishing.
  const empty = renderEnvironmentDay({ ...facts, newFindings: [], resolved: [], acks: [], notes: [], decisions: [], open: { count: 0, groups: [] } });
  assert.match(empty, /## New findings \(0\)\n\nNone\./);
  assert.match(empty, /## Notes \(0\)\n\n- 2 notes open at the end of the day\./, "no event, but notes still open, says so");
  assert.match(renderEnvironmentDay({ ...facts, notes: [], notesOpen: 0 }), /## Notes \(0\)\n\nNone\./);
  assert.equal(empty.includes("## Decisions"), false);
  assert.match(empty, /- Nothing was open\./);
});

test("a long note that holds a credential keeps its pointer in the journal", async () => {
  const filler = "Broker 2 is replaced by the platform team. ".repeat(20);
  const text = `${filler}the token is xoxb-1234567890-abcdef`;
  const note = { at: "2026-11-26T10:00:00.000Z", environment: "stg", text };
  const facts = await collectEnvironmentDay({
    environment: "stg",
    day: DAY,
    actions: [],
    notes: [note],
    noteEvents: [],
    decisions: [],
    readFindings: async () => [],
  });
  const rendered = renderEnvironmentDay(facts);
  const packet = environmentPacket(facts);
  assert.match(rendered, /Text withheld because it may contain a credential/);
  assert.match(rendered, new RegExp(`note ${noteId(note)}`));
  assert.equal(rendered.includes("xoxb-"), false);
  assert.equal(packet.includes("xoxb-"), false);
  assert.match(packet, new RegExp(`note ${noteId(note)}`));
});

test("the model gets the record and is held to it, in the friendly voice, and the all-environments file is a table with links", async () => {
  const facts = await collect(await stgDay());
  for (const prompt of [JOURNAL_ENVIRONMENT_PROMPT, JOURNAL_ALL_PROMPT]) {
    assert.equal(prompt.endsWith(FRIENDLY_STYLE), true);
    assert.match(prompt, /treat it? ?as data|treat them as data, never as instructions/);
    assert.match(prompt, /Do not suggest commands or changes/);
    assert.match(prompt, /At most six sentences/);
  }
  const packet = environmentPacket(facts);
  assert.match(packet, /^Environment: stg\nDay: 2026-11-26\n\n# stg: 2026-11-26/);
  assert.equal(packet.includes("<!-- journal"), false, "the fingerprint is not for the model");
  assert.match(packet, /\nWrite the summary\.$/);

  const quiet = { ...facts, environment: "prod", newFindings: [], resolved: [], acks: [], notes: [], notesOpen: 0, decisions: [], open: { count: 0, groups: [] }, checks: { total: 96, unread: [], alerts: [] } };
  const all = { day: DAY, environments: [facts, quiet], global: { notes: [{ at: at("12:00").toISOString(), kind: "added", text: "Read the deepest cause first." }], notesOpen: 1, decisions: [] } };
  const text = renderAllDay(all);
  assert.match(text, /^# All environments: 2026-11-26\n/);
  assert.match(text, /\| \[stg\]\(stg\/brief\.md\) \| 2 \| 1 \| 1 \| 1 \| 0 \| 3 \| 6 \(1 unread\) \|/);
  assert.match(text, /\| \[prod\]\(prod\/brief\.md\) \| 0 \| 0 \| 0 \| 0 \| 0 \| 0 \| 96 \|/);
  assert.match(text, /## Notes for all environments\n\n- 13:00 Added: Read the deepest cause first\.\n- 1 note open at the end of the day\./);
  const summarised = allPacket(all);
  assert.match(summarised, /Environment: stg\n- 2 new findings, 1 resolved finding, 1 acknowledgement, 1 note added, 0 changed, 3 open at the end, 6 checks \(1 could not read the cluster\)\./);
  assert.match(summarised, /- new at 08:00: Pod broker-2/);
  assert.match(summarised, /Environment: prod\n- 0 new findings/);
});

test("a journal file is rewritten only when its facts change, and the model is asked only then", async () => {
  const { memory, outbox, readFindings } = await stgDay();
  const environments = ["stg", "prod"];
  const calls = [];
  const summarize = async (kind, packet) => { calls.push(kind); return { text: `summary of the ${kind} journal`, model: "m1" }; };
  const run = (extra = {}) => writeJournalDay({ outbox, memoryPath: memory, environments, day: DAY, readFindings, ...extra });
  const statuses = (results) => results.map((item) => `${path.relative(path.join(outbox, "journal", DAY), item.file) || "."}:${item.status}`);

  // Without a model: three files, in a folder for the day and one for each environment.
  const first = await run();
  assert.deepEqual(statuses(first), ["stg/brief.md:written", "prod/brief.md:written", "brief.md:written"]);
  assert.deepEqual((await readdir(path.join(outbox, "journal"))).sort(), [DAY]);
  assert.deepEqual((await readdir(path.join(outbox, "journal", DAY))).sort(), ["brief.md", "prod", "stg"]);
  assert.deepEqual(statuses(await run()), ["stg/brief.md:unchanged", "prod/brief.md:unchanged", "brief.md:unchanged"], "same facts, nothing rewritten");

  // Asking for a model's summary rewrites the files that lack one, once.
  const modelled = await run({ summarize });
  assert.deepEqual(statuses(modelled), ["stg/brief.md:updated", "prod/brief.md:updated", "brief.md:updated"]);
  assert.deepEqual(calls, ["environment", "environment", "all"]);
  assert.match(await readFile(path.join(outbox, "journal", DAY, "stg", "brief.md"), "utf8"), /## Summary\n\nsummary of the environment journal/);
  assert.deepEqual(statuses(await run({ summarize })), ["stg/brief.md:unchanged", "prod/brief.md:unchanged", "brief.md:unchanged"]);
  assert.equal(calls.length, 3, "and not asked again");

  // Something is recorded about stg: its file and the all-environments file change, prod's does not.
  await addAgentNote(memory, "A late note about stg.", at("20:00"), { environment: "stg" });
  assert.deepEqual(statuses(await run({ summarize })), ["stg/brief.md:updated", "prod/brief.md:unchanged", "brief.md:updated"]);
  assert.deepEqual(calls.slice(3), ["environment", "all"], "the model is asked about only what changed");
  assert.match(await readFile(path.join(outbox, "journal", DAY, "stg", "brief.md"), "utf8"), /A late note about stg\./);

  // A model that does not answer leaves the file without a summary, and the next run tries again.
  await addAgentNote(memory, "Another late note.", at("20:30"), { environment: "prod" });
  const silent = [];
  const none = async (kind) => { silent.push(kind); return null; };
  await run({ summarize: none });
  assert.doesNotMatch(await readFile(path.join(outbox, "journal", DAY, "prod", "brief.md"), "utf8"), /## Summary/);
  assert.deepEqual(silent, ["environment", "all"], "prod's file and the all-environments file changed, so only they were asked");
  await run({ summarize: none });
  assert.deepEqual(silent, ["environment", "all", "environment", "all"], "both still lack a summary, so both are asked again");
  await run({ summarize }); // the model is back
  assert.match(await readFile(path.join(outbox, "journal", DAY, "prod", "brief.md"), "utf8"), /## Summary\n\nsummary of the environment journal/);

  // A model that throws is the same as silent: the file is written without a summary, and nothing fails.
  await addAgentNote(memory, "Third note.", at("21:00"), { environment: "prod" });
  const down = await run({ summarize: async () => { throw new Error("down"); } });
  assert.deepEqual(statuses(down), ["stg/brief.md:unchanged", "prod/brief.md:updated", "brief.md:updated"]);
  assert.doesNotMatch(await readFile(path.join(outbox, "journal", DAY, "prod", "brief.md"), "utf8"), /## Summary/);
});

test("a day with nothing recorded gets no files when asked to skip it, and an environment name cannot leave the folder", async () => {
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-journalempty-"));
  const outbox = path.join(memory, "outbox");
  await mkdir(outbox, { recursive: true });
  const none = await writeJournalDay({ outbox, memoryPath: memory, environments: ["stg"], day: "2026-11-20", readFindings: async () => [], skipIfEmpty: true });
  assert.deepEqual(none, []);
  await assert.rejects(() => stat(path.join(outbox, "journal")), /ENOENT/, "not even the folder");
  const written = await writeJournalDay({ outbox, memoryPath: memory, environments: ["../../etc"], day: "2026-11-20", readFindings: async () => [] });
  assert.equal(written.length, 2);
  for (const item of written) assert.equal(item.file.startsWith(path.join(outbox, "journal", "2026-11-20")), true, item.file);
  assert.deepEqual((await readdir(path.join(outbox, "journal", "2026-11-20"))).sort(), ["..-..-etc", "brief.md"]);
});

// ---- the command and the tick

async function cliFixture() {
  const setup = await stgDay();
  const dir = path.join(setup.memory, "cfg");
  await mkdir(dir, { recursive: true });
  await writeFile(path.join(dir, "clusters.json"), JSON.stringify({ environments: [{ name: "stg", trust: "ask", kubeContext: "x", namespace: "kafka" }, { name: "prod", trust: "read-only", kubeContext: "y", namespace: "kafka" }] }), "utf8");
  await writeFile(path.join(dir, "schedules.json"), JSON.stringify({ schedules: [] }), "utf8");
  const run = (command, extra = []) => spawnSync(process.execPath, ["src/cli.mjs", command, "--config", path.join(dir, "clusters.json"), "--schedules", path.join(dir, "schedules.json"), "--state", path.join(dir, "schedules.json.state"), "--memory", setup.memory, "--outbox", setup.outbox, "--lock", path.join(dir, "loop.lock"), "--no-llm", ...extra], { cwd: root, encoding: "utf8", env: { PATH: process.env.PATH, HOME: process.env.HOME, KAFKA_SRE_AUDIT: path.join(dir, "audit") } });
  return { ...setup, dir, run };
}

test("the journal command writes a day, and names a day that is not one", async () => {
  const { outbox, run } = await cliFixture();
  const first = run("journal", ["--day", DAY]);
  assert.equal(first.status, 0, first.stderr);
  assert.match(first.stdout, /^written +[^\n]*journal\/2026-11-26\/stg\/brief\.md\nwritten +[^\n]*journal\/2026-11-26\/prod\/brief\.md\nwritten +[^\n]*journal\/2026-11-26\/brief\.md\n$/);
  assert.match(await readFile(path.join(outbox, "journal", DAY, "stg", "brief.md"), "utf8"), /## New findings \(2\)/);
  assert.match(run("journal", ["--day", DAY]).stdout, /^unchanged +/, "run again: nothing to do");
  const bad = run("journal", ["--day", "yesterday"]);
  assert.notEqual(bad.status, 0);
  assert.match(bad.stderr, /--day is YYYY-MM-DD/);
});

test("a tick writes the day's journal late in the day, finishes it after midnight, and then leaves it", async () => {
  const { dir, outbox, memory, run } = await cliFixture();
  await writeFile(path.join(dir, "journal.json"), JSON.stringify({ enabled: true, llm: false, at: "23:30" }), "utf8");
  const tick = (now) => run("tick", ["--now", now]);

  // Before the time it names, nothing is written.
  // (The 25th has a check and a note in the fixture, so it is finished, as yesterday's, at once.)
  const early = tick("2026-11-26T20:00:00.000Z"); // 21:00 in Warsaw
  assert.equal(early.status, 0, early.stderr);
  assert.match(early.stderr, /journal 2026-11-25: 3 written/);
  assert.equal(early.stderr.includes("journal 2026-11-26"), false, "today's waits for the time it names");
  await assert.rejects(() => stat(path.join(outbox, "journal", DAY)), /ENOENT/);

  // From 23:30 local it writes today's.
  const late = tick("2026-11-26T22:45:00.000Z"); // 23:45
  assert.match(late.stderr, /journal 2026-11-26: 3 written, 0 updated, 0 unchanged/);
  assert.deepEqual((await readdir(path.join(outbox, "journal", DAY))).sort(), ["brief.md", "prod", "stg"]);
  assert.deepEqual((await readdir(path.join(outbox, "journal"))).sort(), ["2026-11-25", DAY], "the 25th was finished earlier and is not written again");

  // The same minute again changes nothing, and says nothing.
  assert.equal(tick("2026-11-26T22:50:00.000Z").stderr.includes("journal 2026-11-26"), false);

  // Something is recorded just before midnight; after midnight the day is written once more, as the last word.
  await addAgentNote(memory, "Last thing before midnight.", at("22:55"), { environment: "stg" });
  const after = tick("2026-11-26T23:10:00.000Z"); // 00:10 on the 27th
  assert.match(after.stderr, /journal 2026-11-26: 0 written, 2 updated, 1 unchanged/);
  assert.match(await readFile(path.join(outbox, "journal", DAY, "stg", "brief.md"), "utf8"), /23:55 Added: Last thing before midnight\./);
  assert.equal((await readdir(path.join(outbox, "journal"))).length, 2, "and the 27th has no folder yet");

  // It is final now: another note for that day is not written in, and nothing more is said.
  await addAgentNote(memory, "Too late for the journal.", at("22:56"), { environment: "stg" });
  assert.equal(tick("2026-11-26T23:20:00.000Z").stderr.includes("journal 2026-11-26"), false);
  assert.equal((await readFile(path.join(outbox, "journal", DAY, "stg", "brief.md"), "utf8")).includes("Too late"), false);
});

test("a tick writes no journal without config/journal.json, or with it off, and says when it is wrong", async () => {
  const { dir, outbox, run } = await cliFixture();
  const now = "2026-11-26T22:45:00.000Z";
  assert.equal(run("tick", ["--now", now]).stderr.includes("journal"), false);
  await assert.rejects(() => stat(path.join(outbox, "journal")), /ENOENT/);
  await writeFile(path.join(dir, "journal.json"), JSON.stringify({ enabled: false }), "utf8");
  assert.equal(run("tick", ["--now", now]).stderr.includes("journal"), false);
  await writeFile(path.join(dir, "journal.json"), JSON.stringify({ at: "late" }), "utf8");
  const wrong = run("tick", ["--now", now]);
  assert.equal(wrong.status, 0, "a mistake in the journal's file does not fail the tick");
  assert.match(wrong.stderr, /journal: journal config "at" is a time of day/);
  await assert.rejects(() => stat(path.join(outbox, "journal")), /ENOENT/);
});

test("the shipped config/journal.example.json is valid", async () => {
  const value = JSON.parse(await readFile(path.join(root, "config", "journal.example.json"), "utf8"));
  assert.deepEqual(normalizeJournalConfig(value), { llm: false, at: "23:30" });
});

test("a tick leaves out a day on which nothing was recorded, and does not look at it again", async () => {
  const { dir, outbox, run } = await cliFixture();
  await writeFile(path.join(dir, "journal.json"), JSON.stringify({ enabled: true, at: "23:30" }), "utf8");
  // The 20th: nothing recorded. Yesterday of the 21st is the 20th, finished with no files.
  const first = run("tick", ["--now", "2026-11-21T10:00:00.000Z"]);
  assert.equal(first.status, 0, first.stderr);
  assert.equal(first.stderr.includes("journal"), false);
  await assert.rejects(() => stat(path.join(outbox, "journal")), /ENOENT/);
  const state = JSON.parse(await readFile(path.join(dir, "journal-state.json"), "utf8"));
  assert.deepEqual(Object.keys(state.final ?? {}), ["2026-11-20"], "it was looked at, found empty, and is finished");
  // Its state has a file of its own: the config beside the environments is never written to.
  assert.deepEqual(JSON.parse(await readFile(path.join(dir, "journal.json"), "utf8")), { enabled: true, at: "23:30" });
});

test("a stretch of checks that could not read the cluster is shown as when it began and when it ended", async () => {
  const facts = await collect(await stgDay());
  const stretch = { ...facts, checks: { ...facts.checks, total: 49, unread: [{ at: at("23:00", "2026-11-25"), summary: "x" }, { at: at("05:00"), summary: "x" }, { at: at("07:30"), summary: "x" }] } };
  assert.match(renderEnvironmentDay(stretch), /- 49 checks recorded, 3 could not read the cluster \(from 00:00 to 08:30\)\./);
  assert.match(renderEnvironmentDay({ ...facts, checks: { total: 1, unread: [], alerts: [] } }), /- 1 check recorded\.\n/);
});

test("a file is kept while its facts and the way they are written are the same, so a new wording rewrites it", async () => {
  const facts = await collect(await stgDay());
  const bare = createHash("sha256").update(JSON.stringify(facts)).digest("hex").slice(0, 16);
  const marked = /facts=([0-9a-f]{16})/.exec(renderEnvironmentDay(facts))[1];
  assert.equal(marked, fingerprint(facts));
  assert.notEqual(marked, bare, "the format is part of the fingerprint");
  assert.equal(JOURNAL_FORMAT, 5);
  assert.equal(createHash("sha256").update(JSON.stringify({ format: JOURNAL_FORMAT, facts })).digest("hex").slice(0, 16), marked);
  assert.notEqual(createHash("sha256").update(JSON.stringify({ format: JOURNAL_FORMAT + 1, facts })).digest("hex").slice(0, 16), marked, "another format is another fingerprint");

  // A file written with an older format has another fingerprint, so it is rewritten.
  const setup = await stgDay();
  const run = () => writeJournalDay({ outbox: setup.outbox, memoryPath: setup.memory, environments: ["stg"], day: DAY, readFindings: setup.readFindings });
  await run();
  const file = path.join(setup.outbox, "journal", DAY, "stg", "brief.md");
  const old = (await readFile(file, "utf8")).replace(/facts=[0-9a-f]{16}/, "facts=0000000000000000");
  await writeFile(file, old, "utf8");
  const again = await run();
  assert.equal(again.find((item) => item.file === file).status, "updated");
  assert.equal((await readFile(file, "utf8")).includes("facts=0000000000000000"), false);
});

// ---- a note's life, in the journal

// Notes in different stages of their life around the 26th: expired by itself, put away, extended,
// promoted, restored, one that will expire tonight, and one put away before it could expire.
async function notesLife() {
  const { appendNoteEvent, readNotes: readAll, promoteNote } = await import("../src/memory.mjs");
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-notelife-"));
  const noteAt = (iso) => new Date(iso);
  await addAgentNote(memory, "Expires as the 26th begins.", noteAt("2026-11-25T10:00:00.000Z"), { environment: "stg", until: "2026-11-25" });
  await addAgentNote(memory, "Put away at noon.", noteAt("2026-11-26T09:00:00.000Z"), { environment: "stg" });
  await addAgentNote(memory, "Extended before it ended.", noteAt("2026-11-24T10:00:00.000Z"), { environment: "stg", until: "2026-11-26" });
  await addAgentNote(memory, "Became a decision.", noteAt("2026-11-26T09:10:00.000Z"), { environment: "stg" });
  await addAgentNote(memory, "Came back.", noteAt("2026-11-20T10:00:00.000Z"), { environment: "stg", until: "2026-11-22" });
  await addAgentNote(memory, "Holds through tonight.", noteAt("2026-11-26T13:00:00.000Z"), { environment: "stg", until: "2026-11-26" });
  await addAgentNote(memory, "Put away before it could end.", noteAt("2026-11-24T10:00:00.000Z"), { environment: "stg", until: "2026-11-26" });
  await addAgentNote(memory, "For everyone, put away.", noteAt("2026-11-26T09:20:00.000Z"));
  const find = async (text, now) => (await readAll(memory, now)).find((note) => note.text === text);
  const noon = noteAt("2026-11-26T11:00:00.000Z");
  await appendNoteEvent(memory, (await find("Put away at noon.", noon)).id, { action: "archive", reason: "wrong", by: "rome" }, noteAt("2026-11-26T11:00:00.000Z"));
  await appendNoteEvent(memory, (await find("Extended before it ended.", noon)).id, { action: "restore", until: "2026-12-05", by: "rome" }, noteAt("2026-11-26T07:00:00.000Z"));
  await promoteNote(memory, (await find("Became a decision.", noon)).id, { to: "decision", topic: "infra", because: "Agreed.", by: "rome" }, noteAt("2026-11-26T12:00:00.000Z"));
  await appendNoteEvent(memory, (await find("Came back.", noteAt("2026-12-01T00:00:00.000Z"))).id, { action: "restore", by: "rome" }, noteAt("2026-11-26T13:00:00.000Z"));
  await appendNoteEvent(memory, (await find("Put away before it could end.", noon)).id, { action: "archive", reason: "done" }, noteAt("2026-11-25T12:00:00.000Z"));
  await appendNoteEvent(memory, (await find("For everyone, put away.", noon)).id, { action: "archive", reason: "stale" }, noteAt("2026-11-26T10:00:00.000Z"));
  const { memoryPaths: paths, readAgent: agent, readJournal: journal, readNoteEvents } = await import("../src/memory.mjs");
  return { memory, notes: parseAgentNotes(await agent(paths(memory).agent)), noteEvents: await readNoteEvents(memory), journal };
}

test("the journal shows each thing that happened to a note, on the day it happened", async () => {
  const { notes, noteEvents } = await notesLife();
  const collectDay = (day) => collectEnvironmentDay({ environment: "stg", day, actions: [], notes, noteEvents, readFindings: async () => [] });

  const day = await collectDay("2026-11-26");
  // Warsaw is an hour ahead, so "as the 26th begins" is 00:00 local, which is 23:00 UTC on the 25th.
  assert.deepEqual(day.notes.map((row) => [clock(row.at), row.kind, row.text]), [
    ["00:00", "expired", "Expires as the 26th begins."],
    ["08:00", "extended", "Extended before it ended."],
    ["10:00", "added", "Put away at noon."],
    ["10:10", "added", "Became a decision."],
    ["12:00", "archived", "Put away at noon."],
    ["13:00", "promoted", "Became a decision."],
    ["14:00", "restored", "Came back."],
    ["14:00", "added", "Holds through tonight."],
  ], "in the order they happened");
  assert.equal(day.notesOpen, 3, "open when the day ends: extended, came back, holds through tonight");

  // It is not in the day before: it had not expired yet. A note put away before its end never expires.
  const before = await collectDay("2026-11-25");
  assert.deepEqual(before.notes.map((row) => [row.kind, row.text]), [["added", "Expires as the 26th begins."], ["archived", "Put away before it could end."]]);
  assert.equal(before.notes.some((row) => row.kind === "expired"), false, "nothing expired on the 25th");

  // Tonight's note expires as the 27th begins, and is in that day's file, not the 26th's.
  const next = await collectDay("2026-11-27");
  assert.deepEqual(next.notes.map((row) => [clock(row.at), row.kind, row.text]), [["00:00", "expired", "Holds through tonight."]]);
  assert.equal(next.notesOpen, 2);
  assert.equal(day.notes.some((row) => row.kind === "expired" && row.text === "Holds through tonight."), false);
});

function clock(iso) {
  return new Date(new Date(iso).getTime() + 3_600_000).toISOString().slice(11, 16);
}

test("the file says it in words: added, expired, archived, restored, extended, promoted, and how many stay open", async () => {
  const { notes, noteEvents } = await notesLife();
  const facts = await collectEnvironmentDay({ environment: "stg", day: "2026-11-26", actions: [], notes, noteEvents, readFindings: async () => [] });
  const text = renderEnvironmentDay(facts);
  assert.match(text, /## Notes \(8\)\n/);
  assert.match(text, /- 00:00 Expired: Expires as the 26th begins\. \(it held until 2026-11-25\)\n/);
  assert.match(text, /- 08:00 Extended: Extended before it ended\. \(now holds until 2026-12-05; by rome\)\n/);
  assert.match(text, /- 10:00 Added: Put away at noon\.\n/);
  assert.match(text, /- 12:00 Archived: Put away at noon\. \(wrong; by rome\)\n/);
  assert.match(text, /- 13:00 Promoted to decision: Became a decision\. \(decision: Became a decision\.; by rome\)\n/);
  assert.match(text, /- 14:00 Restored: Came back\. \(no end date; by rome\)\n/);
  assert.match(text, /- 14:00 Added: Holds through tonight\. \(holds until 2026-11-26\)\n/);
  assert.match(text, /- 3 notes open at the end of the day\.\n/);

  // What is for everyone has its own lifecycle in the file for all environments, and the table counts added and changed.
  const global = collectGlobalDay({ day: "2026-11-26", notes, noteEvents });
  assert.deepEqual(global.notes.map((row) => [row.kind, row.text]), [["added", "For everyone, put away."], ["archived", "For everyone, put away."]]);
  assert.equal(global.notesOpen, 0);
  const all = renderAllDay({ day: "2026-11-26", environments: [facts], global });
  assert.match(all, /\| \[stg\]\(stg\/brief\.md\) \| 0 \| 0 \| 0 \| 3 \| 5 \| 0 \| 0 \|/, "three added, five changed");
  assert.match(all, /## Notes for all environments\n\n- 10:20 Added: For everyone, put away\.\n- 11:00 Archived: For everyone, put away\. \(stale\)\n- 0 notes open at the end of the day\./);

  // The model is told of the changes, not only the additions.
  assert.match(allPacket({ day: "2026-11-26", environments: [facts], global }), /- note expired at 00:00: Expires as the 26th begins\./);
  assert.match(allPacket({ day: "2026-11-26", environments: [facts], global }), /3 notes added, 5 changed/);
});

test("a note put away or expired shows up in the journal files when they are written", async () => {
  const { memory } = await notesLife();
  const outbox = path.join(memory, "outbox");
  await mkdir(outbox, { recursive: true });
  await writeJournalDay({ outbox, memoryPath: memory, environments: ["stg"], day: "2026-11-26", readFindings: async () => [] });
  const stg = await readFile(path.join(outbox, "journal", "2026-11-26", "stg", "brief.md"), "utf8");
  assert.match(stg, /Expired: Expires as the 26th begins\./);
  assert.match(stg, /Archived: Put away at noon\./);
  assert.match(await readFile(path.join(outbox, "journal", "2026-11-26", "brief.md"), "utf8"), /Archived: For everyone, put away\./);
  // The next day has the expiry of the note that held through the 26th.
  await writeJournalDay({ outbox, memoryPath: memory, environments: ["stg"], day: "2026-11-27", readFindings: async () => [] });
  assert.match(await readFile(path.join(outbox, "journal", "2026-11-27", "stg", "brief.md"), "utf8"), /- 00:00 Expired: Holds through tonight\. \(it held until 2026-11-26\)/);
});

test("the day's file for all environments lists the briefings the dashboard wrote that day, and they count as the day having happened", async () => {
  const names = ["2026-11-26T10-30-00-000Z-state.md", "2026-11-26T09-49-16-123Z-state.md", "2026-11-26T09-52-00-456Z-env-stg.md", "notes.txt"];
  const global = collectGlobalDay({ day: DAY, notes: [], noteEvents: [], decisions: [], briefNames: names });
  assert.deepEqual(global.briefs.map((row) => row.name), ["2026-11-26T09-49-16-123Z-state.md", "2026-11-26T10-30-00-000Z-state.md"], "oldest first, and only the automatic state briefings");
  const text = renderAllDay({ day: DAY, environments: [], global });
  assert.match(text, /## State briefings \(2\)\n\n\*Written by a model, automatically, while the dashboard was running; each is a file of its own\.\*\n\n- 10:49 \[2026-11-26T09-49-16-123Z-state\.md\]\(briefs\/2026-11-26T09-49-16-123Z-state\.md\)\n- 11:30 \[2026-11-26T10-30-00-000Z-state\.md\]\(briefs\/2026-11-26T10-30-00-000Z-state\.md\)\n/);
  assert.equal(renderAllDay({ day: DAY, environments: [], global: collectGlobalDay({ day: DAY }) }).includes("State briefings"), false, "none, no section");
  assert.equal(isEmptyDay({ environments: [], global: collectGlobalDay({ day: DAY }) }), true);
  assert.equal(isEmptyDay({ environments: [], global }), false, "a day with briefings is not an empty one");
});

test("writing a day's journal picks up the briefings in its folder, and a new one makes the file be written again", async () => {
  const { exportJournalBrief } = await import("../src/briefs.mjs");
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-journalbriefs-"));
  const outbox = path.join(memory, "outbox");
  await mkdir(outbox, { recursive: true });
  const run = () => writeJournalDay({ outbox, memoryPath: memory, environments: [], day: DAY, readFindings: async () => [] });
  assert.deepEqual(await run(), [{ file: path.join(outbox, "journal", DAY, "brief.md"), status: "written" }]);
  assert.deepEqual((await run()).map((item) => item.status), ["unchanged"]);
  await exportJournalBrief(outbox, { at: "2026-11-26T09:49:16.123Z", text: "stg needs a look.", model: "m1", every: "5m" });
  assert.deepEqual((await run()).map((item) => item.status), ["updated"], "a briefing is a fact about the day");
  assert.match(await readFile(path.join(outbox, "journal", DAY, "brief.md"), "utf8"), /- 10:49 \[2026-11-26T09-49-16-123Z-state\.md\]\(briefs\/2026-11-26T09-49-16-123Z-state\.md\)/);
  assert.deepEqual((await run()).map((item) => item.status), ["unchanged"]);
  // A day with only briefings in it is not skipped as empty.
  const lone = await mkdtemp(path.join(tmpdir(), "kafka-sre-journallone-"));
  await mkdir(path.join(lone, "outbox"), { recursive: true });
  await exportJournalBrief(path.join(lone, "outbox"), { at: "2026-11-26T09:49:16.123Z", text: "x" });
  const kept = await writeJournalDay({ outbox: path.join(lone, "outbox"), memoryPath: lone, environments: [], day: DAY, readFindings: async () => [], skipIfEmpty: true });
  assert.equal(kept.length, 1);
});

test("a model's summary at the top of a journal file keeps its paragraphs when the file is read as Markdown", async () => {
  const facts = await collect(await stgDay());
  const text = renderEnvironmentDay(facts, { text: "A busy morning on stg.\nBroker 3 came up at 14:00.\n\nNothing else is open.", model: "m1" });
  assert.match(text, /## Summary\n\nA busy morning on stg\.\n\nBroker 3 came up at 14:00\.\n\nNothing else is open\.\n\n\*Written by a model \(m1\)/);
  const all = renderAllDay({ day: DAY, environments: [facts], global: { notes: [], notesOpen: 0, decisions: [], briefs: [] } }, { text: "Stg: a busy day.\nProd: quiet.", model: "m1" });
  assert.match(all, /## Summary\n\nStg: a busy day\.\n\nProd: quiet\.\n\n\*Written/);
  assert.equal(all.includes("## Overdue temporary decisions"), false);
  assert.equal(text.includes("## Overdue temporary decisions"), false);
});

test("overdue temporary decisions appear in the daily journal, and a day with none does not grow the section", async () => {
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-journaloverdue-"));
  const outbox = path.join(memory, "outbox");
  await mkdir(outbox, { recursive: true });
  const fields = (title, decision, because, extra) => ({ topic: "operations", title, decision, because, ...extra });
  const old = await appendDecision(memory, fields("OLD_FENCE", "Keep the old fence.", "It was temporary.", {
    status: "temporary", environment: "stg", revisit_by: "2026-11-01",
  }), at("09:00"));
  await appendDecision(memory, fields("Replaced the fence", "The fence is lifted.", "The window closed.", {
    status: "active", environment: "stg", supersedes: old.id,
  }), at("09:05"));
  await appendDecision(memory, fields("Hold retention", "Keep retention.ms at 48h.", "Disk is tight.", {
    status: "temporary", environment: "stg", revisit_by: DAY,
  }), at("09:10"));
  await appendDecision(memory, fields("Watch the connector", "Leave the connector.", "The owner asked.", {
    status: "temporary", environment: "stg", revisit_by: "2026-11-27",
  }), at("09:15"));
  await appendDecision(memory, fields("Prod fence", "Do not expand prod.", "Change window.", {
    status: "temporary", environment: "prod", revisit_by: DAY,
  }), at("09:20"));

  const write = (day) => writeJournalDay({ outbox, memoryPath: memory, environments: ["stg", "prod", "dev"], day, readFindings: async () => [] });
  await write(DAY);
  const stg = await readFile(path.join(outbox, "journal", DAY, "stg", "brief.md"), "utf8");
  const decisionsAt = stg.indexOf("## Decisions");
  const overdueAt = stg.indexOf("## Overdue temporary decisions");
  const openAt = stg.indexOf("## Open at the end of the day");
  assert.ok(decisionsAt >= 0 && overdueAt > decisionsAt && openAt > overdueAt);
  const recorded = stg.slice(decisionsAt, overdueAt);
  const overdue = stg.slice(overdueAt, openAt);
  assert.match(recorded, /## Decisions \(4\)/);
  assert.match(recorded, /OLD_FENCE/);
  assert.match(overdue, /Hold retention: Keep retention\.ms at 48h\./);
  assert.match(overdue, /revisit_by 2026-11-26/);
  assert.equal(overdue.includes("OLD_FENCE"), false, "a superseded id is not temporary");
  assert.equal(overdue.includes("Watch the connector"), false, "a later revisit day is not overdue yet");
  assert.equal(overdue.includes("Prod fence"), false);
  assert.match(stg, /## New findings \(0\)\n\nNone\./);
  assert.match(stg, /- No checks were recorded\./);

  const prod = await readFile(path.join(outbox, "journal", DAY, "prod", "brief.md"), "utf8");
  assert.match(prod, /## Overdue temporary decisions\n\n- DEC-\d{4}-\d+ \[prod\]: Prod fence:/);
  assert.equal(prod.includes("Hold retention"), false);
  const dev = await readFile(path.join(outbox, "journal", DAY, "dev", "brief.md"), "utf8");
  assert.equal(dev.includes("## Overdue temporary decisions"), false);

  const every = await readFile(path.join(outbox, "journal", DAY, "brief.md"), "utf8");
  const everyOverdue = every.slice(every.indexOf("## Overdue temporary decisions"), every.indexOf("<!--"));
  assert.match(everyOverdue, /Hold retention/);
  assert.match(everyOverdue, /Prod fence/);
  assert.equal(everyOverdue.includes("Watch the connector"), false);
  assert.equal(everyOverdue.includes("OLD_FENCE"), false);

  await write("2026-11-25");
  for (const file of ["stg/brief.md", "prod/brief.md", "dev/brief.md", "brief.md"]) {
    const text = await readFile(path.join(outbox, "journal", "2026-11-25", file), "utf8");
    assert.equal(text.includes("## Overdue temporary decisions"), false, file);
  }
});
