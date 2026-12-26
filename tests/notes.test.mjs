import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import {
  addAgentNote, appendNoteEvent, findNote, formatNotes, listOpenNotes, noteId, outboundNoteText, parseAgentNotes, promoteNote, readAgent, readJournal,
  readNotes, showMemory, writeAgentNotes, memoryPaths, noteLifecycle,
} from "../src/memory.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const at = (iso) => new Date(iso);
const T0 = at("2026-11-26T09:00:00.000Z"); // 10:00 on the 26th, Warsaw
const dir = () => mkdtemp(path.join(tmpdir(), "kafka-sre-notes-"));

test("a note's header may carry the day it holds until, and old headers read as before", () => {
  const notes = parseAgentNotes([
    "# Agent memory", "",
    "## 2026-11-20T10:00:00.000Z", "", "an old note", "",
    "## 2026-11-21T10:00:00.000Z [stg]", "", "an old scoped note", "",
    "## 2026-11-22T10:00:00.000Z until=2026-11-30", "", "for a while", "",
    "## 2026-11-23T10:00:00.000Z [prod] until=2026-12-01", "", "scoped, for a while", "",
  ].join("\n"));
  assert.deepEqual(notes.map((n) => [n.at.slice(0, 10), n.environment, n.until, n.text]), [
    ["2026-11-20", "", "", "an old note"],
    ["2026-11-21", "stg", "", "an old scoped note"],
    ["2026-11-22", "", "2026-11-30", "for a while"],
    ["2026-11-23", "prod", "2026-12-01", "scoped, for a while"],
  ]);
});

test("a note can say until when it holds, and an until that makes no sense is refused", async () => {
  const memory = await dir();
  await addAgentNote(memory, "Owned by team A.", T0, { environment: "stg", until: "2026-11-28" });
  const text = await readAgent(memoryPaths(memory).agent);
  assert.match(text, /## 2026-11-26T09:00:00\.000Z \[stg\] until=2026-11-28\n\nOwned by team A\./);
  assert.equal(parseAgentNotes(text)[0].until, "2026-11-28");
  await addAgentNote(memory, "Today only.", T0, { until: "2026-11-26" });
  await assert.rejects(() => addAgentNote(memory, "x", T0, { until: "2026-11-25" }), /cannot be before today/);
  await assert.rejects(() => addAgentNote(memory, "x", T0, { until: "next week" }), /is a day, YYYY-MM-DD/);
  await assert.rejects(() => addAgentNote(memory, "x", T0, { until: "2026-02-30" }), /is a day/);
});

test("a note has the same id wherever it sits in the file, and after the file is rewritten", async () => {
  const memory = await dir();
  await addAgentNote(memory, "First.", T0, { environment: "stg", until: "2026-12-01" });
  await addAgentNote(memory, "Second.", at("2026-11-26T09:05:00.000Z"));
  const [first, second] = parseAgentNotes(await readAgent(memoryPaths(memory).agent));
  assert.match(noteId(first), /^[0-9a-f]{10}$/);
  assert.notEqual(noteId(first), noteId(second));
  // Tidy rewrites the file from the notes, and must not change what they are called, or keep an expiry out.
  await writeAgentNotes(memory, [second, first]);
  const rewritten = parseAgentNotes(await readAgent(memoryPaths(memory).agent));
  assert.deepEqual(rewritten.map(noteId).sort(), [noteId(first), noteId(second)].sort());
  assert.equal(rewritten.find((n) => n.text === "First.").until, "2026-12-01", "the expiry is kept");
});

test("a rewrite leaves an untouched note that holds a credential and still saves the other note", async () => {
  const memory = await dir();
  const kept = { at: "2026-11-26T09:00:00.000Z", environment: "stg", until: "", text: "the token is xoxb-1234567890-abcdef" };
  const other = { at: "2026-11-26T10:00:00.000Z", environment: "stg", until: "", text: "Prod changes only on Tuesdays." };
  const file = memoryPaths(memory).agent;
  await writeFile(file, `# Agent memory\n\nLocal notes for the agent that runs this harness.\n\n## ${kept.at} [${kept.environment}]\n\n${kept.text}\n\n## ${other.at} [${other.environment}]\n\n${other.text}\n`);
  await writeAgentNotes(memory, [kept, { ...other, text: "Prod changes on Wednesdays." }]);
  const notes = parseAgentNotes(await readAgent(file));
  assert.equal(notes[0].text, kept.text);
  assert.equal(notes[1].text, "Prod changes on Wednesdays.");
  const hidden = (await readNotes(memory, at("2026-11-26T12:00:00.000Z"))).find((note) => note.text === kept.text);
  assert.match(outboundNoteText(hidden), new RegExp(`note ${hidden.id}`));
  assert.equal(outboundNoteText(hidden).includes("xoxb-"), false);
  await assert.rejects(() => writeAgentNotes(memory, [kept, { ...other, text: "the token is xoxb-1234567890-abcdef too" }]), /not saved because it contains a credential/);
  assert.equal((await readAgent(file)).includes("Wednesdays"), true);
  assert.equal((await readAgent(file)).includes("abcdef too"), false);
  await writeAgentNotes(memory, [kept, { at: "2026-11-26T11:00:00.000Z", environment: "stg", until: "", text: "password: Owned by the data team." }]);
  const saved = await readAgent(file);
  assert.match(saved, /password: \[redacted\] by the data team\./);
  assert.equal(saved.includes("Owned by the data team"), false);
  assert.match(saved, /xoxb-1234567890-abcdef/);
});

test("a note is open, then expired by itself the day after its until, Europe/Warsaw", async () => {
  const memory = await dir();
  await addAgentNote(memory, "Until Friday.", T0, { until: "2026-11-27" });
  await addAgentNote(memory, "No end.", T0);
  const state = async (iso) => Object.fromEntries((await readNotes(memory, at(iso))).map((n) => [n.text, n.state]));
  assert.deepEqual(await state("2026-11-27T22:59:00.000Z"), { "Until Friday.": "open", "No end.": "open" }, "23:59 on the 27th in Warsaw: still its last day");
  assert.deepEqual(await state("2026-11-27T23:00:00.000Z"), { "Until Friday.": "expired", "No end.": "open" }, "midnight in Warsaw: the day has ended");
  assert.deepEqual((await listOpenNotes(memory, at("2026-11-29T00:00:00.000Z"))).map((n) => n.text), ["No end."]);
});

test("archive, restore and extend: each is a line, and each makes sense only for the right state", async () => {
  const memory = await dir();
  await addAgentNote(memory, "Until Friday.", T0, { environment: "stg", until: "2026-11-27" });
  const [note] = await readNotes(memory, T0);
  const state = async (iso = "2026-11-26T12:00:00.000Z") => (await readNotes(memory, at(iso)))[0];

  // Archive, with a reason; it can be found by the start of its id.
  const archived = await appendNoteEvent(memory, note.id.slice(0, 5), { action: "archive", reason: "no longer true", by: "rome" }, at("2026-11-26T12:00:00.000Z"));
  assert.equal(archived.note.id, note.id);
  assert.deepEqual([(await state()).state, (await state()).reason], ["archived", "no longer true"]);
  await assert.rejects(() => appendNoteEvent(memory, note.id, { action: "archive" }, T0), /already archived/);
  await assert.rejects(() => appendNoteEvent(memory, note.id, { action: "promote", to: "skill" }, T0), /archived; restore it first/);

  // Restore it with no end date: it is open, and no longer expires.
  await appendNoteEvent(memory, note.id, { action: "restore" }, at("2026-11-26T13:00:00.000Z"));
  assert.deepEqual([(await state()).state, (await state()).until], ["open", ""]);
  assert.equal((await state("2026-12-31T00:00:00.000Z")).state, "open", "the old expiry is gone");

  // An open note cannot be restored, only extended with a new until.
  await assert.rejects(() => appendNoteEvent(memory, note.id, { action: "restore" }, T0), /already open\. Give an until to extend it/);
  await appendNoteEvent(memory, note.id, { action: "restore", until: "2026-12-05" }, at("2026-11-26T14:00:00.000Z"));
  assert.equal((await state()).until, "2026-12-05");
  assert.equal((await state("2026-12-05T22:00:00.000Z")).state, "open");
  assert.equal((await state("2026-12-05T23:00:00.000Z")).state, "expired");
  // An expired note comes back with a new until, or with none.
  await appendNoteEvent(memory, note.id, { action: "restore", until: "2026-12-20" }, at("2026-12-06T09:00:00.000Z"));
  assert.equal((await state("2026-12-06T10:00:00.000Z")).state, "open");

  await assert.rejects(() => appendNoteEvent(memory, note.id, { action: "restore", until: "2026-11-01" }, at("2026-12-06T09:00:00.000Z")), /cannot be before today/);
  await assert.rejects(() => appendNoteEvent(memory, note.id, { action: "delete" }, T0), /archived, restored, or promoted/);
  // Nothing was lost: every change is a line, and the note itself was never rewritten.
  assert.equal((await readJournal(memoryPaths(memory).notes)).length, 4);
  const secret = "xoxb-1234567890-abcdef";
  await appendNoteEvent(memory, note.id, { action: "archive", reason: `rotated ${secret}`, by: "rome" }, at("2026-12-06T10:00:00.000Z"));
  const hiddenReason = (await readNotes(memory, at("2026-12-06T10:00:00.000Z")))[0];
  const lines = formatNotes([hiddenReason]).join("\n");
  assert.match(lines, /Text withheld because it may contain a credential/);
  assert.match(lines, new RegExp(`note ${hiddenReason.id}`));
  assert.equal(lines.includes(secret), false);
  assert.equal(lines.includes("rotated"), false);
  assert.equal(parseAgentNotes(await readAgent(memoryPaths(memory).agent)).length, 1);
});

test("a note is found by its id or the start of it, and only when that is one note", async () => {
  const memory = await dir();
  for (let i = 0; i < 6; i += 1) await addAgentNote(memory, `Note number ${i}.`, new Date(T0.getTime() + i * 1000));
  const notes = await readNotes(memory, T0);
  assert.equal((await findNote(memory, notes[2].id, T0)).text, "Note number 2.");
  assert.equal((await findNote(memory, notes[2].id.toUpperCase(), T0)).text, "Note number 2.");
  await assert.rejects(() => findNote(memory, "abc", T0), /first four characters or more/);
  await assert.rejects(() => findNote(memory, "zzzz", T0), /No note starts with "zzzz"/);
});

test("a start of an id that fits two notes is refused, naming the problem", async () => {
  // 800 notes among 65,536 four-character starts: some two share one, and the content is fixed, so it always does.
  const memory = await dir();
  const blocks = Array.from({ length: 800 }, (_, i) => `## 2026-11-26T09:${String(Math.floor(i / 60)).padStart(2, "0")}:${String(i % 60).padStart(2, "0")}.000Z\n\nNote ${i}.\n`);
  await writeFile(memoryPaths(memory).agent, `# Agent memory\n\n${blocks.join("\n")}`, "utf8");
  const notes = await readNotes(memory, T0);
  const byStart = new Map();
  let pair = null;
  for (const note of notes) {
    const start = note.id.slice(0, 4);
    if (byStart.has(start)) { pair = [byStart.get(start), note]; break; }
    byStart.set(start, note);
  }
  assert.ok(pair, "two of the 800 share a four-character start");
  await assert.rejects(() => findNote(memory, pair[0].id.slice(0, 4), T0), /More than one note starts with/);
  assert.equal((await findNote(memory, pair[0].id, T0)).id, pair[0].id, "the whole id is always enough");
});

test("a note promoted to a decision or to a skill idea is marked, with a pointer, and not made when it is refused", async () => {
  const memory = await dir();
  await addAgentNote(memory, "Stg connectors are read-only. Do not restart them.", T0, { environment: "stg" });
  await addAgentNote(memory, "When a broker is OOMKilled, read the heap setting first, then the limit.", at("2026-11-26T09:01:00.000Z"));
  const [decisionNote, skillNote] = await readNotes(memory, T0);

  // Refused for lack of a reason: nothing is created and the note is still open.
  await assert.rejects(() => promoteNote(memory, decisionNote.id, { to: "decision", topic: "infra" }, T0), /needs --title, --decision, and --because/);
  assert.equal((await findNote(memory, decisionNote.id, T0)).state, "open");
  assert.deepEqual(await readJournal(memoryPaths(memory).decisions), []);
  await assert.rejects(() => promoteNote(memory, decisionNote.id, { to: "rulebook" }, T0), /promoted to: decision, skill/);

  const decision = await promoteNote(memory, decisionNote.id, { to: "decision", topic: "infra", because: "Fixed upstream.", by: "rome" }, T0);
  assert.equal(decision.pointer, "decision: Stg connectors are read-only.");
  const [recorded] = await readJournal(memoryPaths(memory).decisions);
  assert.deepEqual([recorded.topic, recorded.title, recorded.decision, recorded.because, recorded.environment], ["infra", "Stg connectors are read-only.", "Stg connectors are read-only. Do not restart them.", "Fixed upstream.", "stg"]);
  const promoted = await findNote(memory, decisionNote.id, T0);
  assert.deepEqual([promoted.state, promoted.to, promoted.ref], ["promoted", "decision", "decision: Stg connectors are read-only."]);
  assert.equal((await listOpenNotes(memory, T0)).length, 1, "a promoted note is no longer current: the decision carries it");

  const skill = await promoteNote(memory, skillNote.id, { to: "skill", title: "oom-killed-broker" }, T0);
  const [flag] = await readJournal(memoryPaths(memory).flags);
  assert.deepEqual([flag.kind, flag.title, flag.detail, flag.status], ["skill", "oom-killed-broker", skillNote.text, "open"]);
  assert.equal(skill.pointer, `flag: ${flag.id}`);
  assert.equal((await findNote(memory, skillNote.id, T0)).state, "promoted");
  await assert.rejects(() => promoteNote(memory, skillNote.id, { to: "decision", topic: "infra", because: "x" }, T0), /promoted; restore it first/);

  // A promoted note can be brought back.
  await appendNoteEvent(memory, skillNote.id, { action: "restore" }, T0);
  assert.equal((await findNote(memory, skillNote.id, T0)).state, "open");
});

test("notes are listed with their state and what became of them, and memory show shows the current ones", async () => {
  const memory = await dir();
  await addAgentNote(memory, "Current note.", T0, { environment: "stg", until: "2099-12-31" });
  await addAgentNote(memory, "Put away.", at("2026-11-26T09:01:00.000Z"));
  await addAgentNote(memory, "Gone by itself.", at("2026-11-20T09:01:00.000Z"), { until: "2026-11-22" });
  const notes = await readNotes(memory, T0);
  await appendNoteEvent(memory, notes[1].id, { action: "archive", reason: "wrong" }, T0);
  const all = await readNotes(memory, T0);
  const lines = formatNotes(all).join("\n");
  assert.match(lines, /[0-9a-f]{10}  2026-11-26 \[stg\]  open until 2099-12-31\n    Current note\./);
  assert.match(lines, /archived: wrong\n    Put away\./);
  assert.match(lines, /expired 2026-11-22\n    Gone by itself\./);
  assert.deepEqual(formatNotes([]), ["(none)"]);

  const shown = await showMemory(memory, 20);
  assert.match(shown, /## Agent\n\n[0-9a-f]{10}  2026-11-26 \[stg\]  open until 2099-12-31\n    Current note\./);
  assert.equal(shown.includes("Put away."), false, "a note put away is not in what is shown");
  assert.match(shown, /2 more notes are expired, archived or promoted: node src\/cli\.mjs memory notes --state all/);
});

// ---- the command

function cli(memory, args, now = "2026-11-26T09:00:00.000Z") {
  return spawnSync(process.execPath, ["src/cli.mjs", "memory", ...args, "--memory", memory, "--now", now], { cwd: root, encoding: "utf8", env: { PATH: process.env.PATH, HOME: process.env.HOME, USER: "rome" } });
}

test("memory agent takes --until or --days, and memory notes lists, archives, restores and promotes", async () => {
  const memory = await dir();
  assert.match(cli(memory, ["agent", "--add", "For three days.", "--environment", "stg", "--days", "3"]).stdout, /^agent: written, until 2026-11-29\n$/);
  assert.match(cli(memory, ["agent", "--add", "Until a date.", "--until", "2026-12-24"]).stdout, /^agent: written, until 2026-12-24\n$/);
  assert.match(cli(memory, ["agent", "--add", "No end."]).stdout, /^agent: written\n$/);
  assert.match(cli(memory, ["agent", "--add", "x", "--until", "2026-12-24", "--days", "2"]).stderr, /Give --until or --days, not both/);
  assert.match(cli(memory, ["agent", "--add", "x", "--days", "many"]).stderr, /--days is a whole number/);
  assert.match(cli(memory, ["agent", "--add", "x", "--until", "2020-01-01"]).stderr, /cannot be before today/);

  const list = cli(memory, ["notes"]);
  assert.equal(list.status, 0, list.stderr);
  assert.match(list.stdout, /open until 2026-11-29\n    For three days\./);
  assert.match(list.stdout, /open until 2026-12-24\n    Until a date\./);
  assert.match(list.stdout, /  open\n    No end\./);
  assert.match(cli(memory, ["notes", "--environment", "stg"]).stdout, /For three days\.[\s\S]*Until a date\.[\s\S]*No end\./, "what applies to stg: its own, and what names none");
  assert.doesNotMatch(cli(memory, ["notes", "--environment", "prod"]).stdout, /For three days/);
  const expiring = cli(memory, ["notes", "--expiring"]).stdout;
  assert.match(expiring, /For three days\./);
  assert.doesNotMatch(expiring, /Until a date|No end/);
  assert.match(cli(memory, ["notes", "--state", "nope"]).stderr, /--state is one of: open, expired, archived, promoted, all/);

  const id = /^([0-9a-f]{10})  .*\n    For three days/m.exec(list.stdout)[1];
  assert.match(cli(memory, ["notes", "archive", id.slice(0, 6), "--reason", "done"]).stdout, new RegExp(`^archived ${id}\\n$`));
  assert.doesNotMatch(cli(memory, ["notes"]).stdout, /For three days/);
  assert.match(cli(memory, ["notes", "--state", "archived"]).stdout, /archived: done\n    For three days\./);
  assert.match(cli(memory, ["notes", "restore", id, "--days", "10"]).stdout, new RegExp(`^restored ${id}, until 2026-12-06\\n$`));
  assert.match(cli(memory, ["notes", "restore", id]).stderr, /already open\. Give an until to extend it/);

  // Expired by itself four days later, found with --state expired, and brought back with no end date.
  const later = "2026-12-08T09:00:00.000Z";
  assert.match(cli(memory, ["notes", "--state", "expired"], later).stdout, /expired 2026-12-06\n    For three days\./);
  assert.match(cli(memory, ["notes", "restore", id], later).stdout, /with no end date/);

  const note = /^([0-9a-f]{10})  .*\n    Until a date/m.exec(cli(memory, ["notes"]).stdout)[1];
  assert.match(cli(memory, ["notes", "promote", note, "--to", "decision", "--topic", "infra"]).stderr, /needs --title, --decision, and --because/);
  assert.match(cli(memory, ["notes", "promote", note, "--to", "decision", "--topic", "infra", "--because", "Agreed with the owner."]).stdout, new RegExp(`^promoted ${note} to decision: Until a date\\.\\n$`));
  assert.match(cli(memory, ["notes", "--state", "promoted"]).stdout, /promoted to decision \(decision: Until a date\.\)/);
  assert.match(cli(memory, ["notes", "promote", note, "--to", "skill"]).stderr, /promoted; restore it first/);
  assert.match(cli(memory, ["notes", "promote", id, "--to", "runbook"]).stderr, /--to is one of: decision, skill/);
  assert.match(cli(memory, ["notes", "archive"]).stderr, /needs a note id/);
  assert.match(cli(memory, ["notes", "archive", "zzzz"]).stderr, /No note starts with "zzzz"/);
  assert.match(cli(memory, ["notes", "shred", "abcd"]).stderr, /takes one of: list, archive, restore, promote/);
});

test("a note's whole life is worked out in order, up to a horizon that is not included", () => {
  const note = { at: "2026-11-20T10:00:00.000Z", environment: "stg", until: "2026-11-22", text: "A note." };
  const id = noteId(note);
  const kinds = (events) => events.map((event) => `${event.kind}@${event.at.slice(0, 16)}`);
  // Added, then expired as the 23rd begins in Warsaw (22:00... 23:00 UTC), then restored with no end, then archived.
  const rawEvents = [
    { id, action: "restore", at: "2026-11-25T09:00:00.000Z", until: "", by: "rome" },
    { id, action: "archive", at: "2026-11-26T09:00:00.000Z", reason: "done" },
    { id: "ffffffffff", action: "archive", at: "2026-11-26T09:00:00.000Z" },
    { id, action: "delete", at: "2026-11-26T10:00:00.000Z" },
  ];
  const full = noteLifecycle([note], rawEvents, new Date("2026-12-01T00:00:00.000Z"));
  assert.deepEqual(kinds(full.events), ["added@2026-11-20T10:00", "expired@2026-11-22T23:00", "restored@2026-11-25T09:00", "archived@2026-11-26T09:00"], "an event of another note, and one that is no action, are ignored");
  assert.equal(full.openIds.has(id), false);

  // The horizon is not included: something at the horizon belongs to what comes after it.
  const atExpiry = noteLifecycle([note], [], new Date("2026-11-22T23:00:00.000Z"));
  assert.deepEqual(kinds(atExpiry.events), ["added@2026-11-20T10:00"], "its expiry is at the horizon, so not yet");
  assert.equal(atExpiry.openIds.has(id), true);
  assert.deepEqual(kinds(noteLifecycle([note], [], new Date("2026-11-22T23:00:00.001Z")).events), ["added@2026-11-20T10:00", "expired@2026-11-22T23:00"]);
  assert.deepEqual(noteLifecycle([note], [], new Date("2026-11-20T10:00:00.000Z")).events, [], "not yet written at the horizon");

  // Extended before it ends: it does not expire at the old time.
  const extended = noteLifecycle([note], [{ id, action: "restore", at: "2026-11-21T09:00:00.000Z", until: "2026-12-10" }], new Date("2026-11-30T00:00:00.000Z"));
  assert.deepEqual(kinds(extended.events), ["added@2026-11-20T10:00", "extended@2026-11-21T09:00"]);
  assert.equal(extended.openIds.has(id), true);
});
