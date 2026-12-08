import assert from "node:assert/strict";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { DIGEST_INSTRUCTIONS, DIGEST_SYSTEM_PROMPT, NOTE_INSTRUCTIONS, NOTE_SYSTEM_PROMPT } from "../src/dashboard.mjs";
import { composePrompt, loadPrompts, normalizePrompts } from "../src/prompts.mjs";
import { STATE_BRIEF_INSTRUCTIONS, STATE_BRIEF_SYSTEM_PROMPT } from "../src/state-brief.mjs";
import { BRIEF_LAYOUT, FRIENDLY_STYLE } from "../src/style.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

test("with no prompts, each task gets exactly its built-in prompt", () => {
  assert.equal(composePrompt("stateBrief", STATE_BRIEF_INSTRUCTIONS, { brief: true }), STATE_BRIEF_SYSTEM_PROMPT);
  assert.equal(composePrompt("digest", DIGEST_INSTRUCTIONS, { brief: true }), DIGEST_SYSTEM_PROMPT);
  assert.equal(composePrompt("note", NOTE_INSTRUCTIONS), NOTE_SYSTEM_PROMPT);
});

test("a key replaces that task's instructions and keeps the style, and a layout replaces how briefs are laid out", () => {
  const mine = composePrompt("stateBrief", STATE_BRIEF_INSTRUCTIONS, { brief: true }, { stateBrief: "Brief me.", briefLayout: "Use a table." });
  assert.equal(mine.startsWith("Brief me. "), true);
  assert.equal(mine.endsWith("Use a table."), true);
  assert.equal(mine.includes(BRIEF_LAYOUT), false);
  assert.match(mine, /Never use these words or phrases: delve/, "the banned words stay");
  // The layout is for briefs only; a note keeps the plain style whatever it says.
  const note = composePrompt("note", NOTE_INSTRUCTIONS, {}, { briefLayout: "Use a table.", note: "A note." });
  assert.equal(note, `A note. ${FRIENDLY_STYLE}`);
  // Another key leaves this task alone.
  assert.equal(composePrompt("digest", DIGEST_INSTRUCTIONS, { brief: true }, { stateBrief: "Brief me." }), DIGEST_SYSTEM_PROMPT);
});

test("prompts are checked: known keys, real text, a size a small model can take", () => {
  assert.deepEqual(normalizePrompts({ $comment: "x", note: "  Write a note.  " }), { note: "Write a note." });
  assert.throws(() => normalizePrompts([]), /must be an object/);
  assert.throws(() => normalizePrompts({ journal: "x" }), /no prompt "journal"\. Known: stateBrief, digest, note, briefLayout/);
  assert.throws(() => normalizePrompts({ note: "  " }), /"note" must be some text/);
  assert.throws(() => normalizePrompts({ note: 3 }), /"note" must be some text/);
  assert.throws(() => normalizePrompts({ note: "x".repeat(4001) }), /over the 4000/);
});

test("the prompts file is read as it is now, and a missing or wrong one is the built-in prompts, never an error thrown", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-prompts-"));
  const file = path.join(dir, "prompts.json");
  assert.deepEqual(await loadPrompts(""), { prompts: {}, error: "" });
  assert.deepEqual(await loadPrompts(file), { prompts: {}, error: "" }, "no file");
  await writeFile(file, JSON.stringify({ digest: "Condense." }), "utf8");
  assert.deepEqual(await loadPrompts(file), { prompts: { digest: "Condense." }, error: "" });
  await writeFile(file, JSON.stringify({ digest: "Condensed again." }), "utf8");
  assert.equal((await loadPrompts(file)).prompts.digest, "Condensed again.", "an edit applies with no restart");
  await writeFile(file, "{ nope", "utf8");
  const broken = await loadPrompts(file);
  assert.deepEqual(broken.prompts, {});
  assert.match(broken.error, /is not valid JSON/);
  await writeFile(file, JSON.stringify({ colour: "red" }), "utf8");
  assert.match((await loadPrompts(file)).error, /no prompt "colour"/);
});

test("the example file is valid and says the same as the built-in prompts for the pieces it shows", async () => {
  const example = JSON.parse(await readFile(path.join(root, "config", "prompts.example.json"), "utf8"));
  const prompts = normalizePrompts(example);
  assert.deepEqual(Object.keys(prompts).sort(), ["briefLayout", "digest", "note", "stateBrief"]);
  assert.equal(prompts.briefLayout, BRIEF_LAYOUT);
});
