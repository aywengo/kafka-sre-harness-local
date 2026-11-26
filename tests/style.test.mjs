import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { DEFAULT_SYSTEM_PROMPT } from "../src/llm.mjs";
import { NOTE_SYSTEM_PROMPT, DIGEST_SYSTEM_PROMPT, TIDY_SYSTEM_PROMPT } from "../src/dashboard.mjs";
import { STATE_BRIEF_SYSTEM_PROMPT } from "../src/state-brief.mjs";
import { BANNED_WORDS, FRIENDLY_STYLE } from "../src/style.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

test("the banned words are the skill's own list, less the project's name", async () => {
  const skill = await readFile(path.join(root, "skills", "no-ai-slop", "SKILL.md"), "utf8");
  const line = /^Banned outright: (.+)\.$/m.exec(skill)?.[1];
  assert.ok(line, "the skill still has its list");
  const theirs = line.split(", ").map((word) => word.trim());
  assert.deepEqual(BANNED_WORDS, theirs.filter((word) => word !== "harness"));
  assert.equal(theirs.includes("harness"), true, "and the one left out is really on their list");
});

test("the style asks for warmth and plain words, follows its own rules, and stays short", () => {
  assert.match(FRIENDLY_STYLE, /friendly, steady colleague/);
  assert.match(FRIENDLY_STYLE, /A little warmth is welcome/);
  assert.match(FRIENDLY_STYLE, /put the point first/);
  assert.match(FRIENDLY_STYLE, /Keep real uncertainty in/);
  for (const word of BANNED_WORDS) assert.equal(FRIENDLY_STYLE.includes(word), true, word);
  const rules = FRIENDLY_STYLE.replace(/Never use these words or phrases:.*$/, "");
  assert.equal(/\u2014/.test(FRIENDLY_STYLE), false, "no em dash in the text that forbids them");
  assert.equal(/\*\*|^#|!/m.test(rules), false, "no bold, headings or exclamation marks in the style itself");
  assert.ok(FRIENDLY_STYLE.length < 1300, `it is ${FRIENDLY_STYLE.length} characters, small enough to send with every question to a small model`);
});

test("every prompt that makes the model write words for a person carries the style, and keeps its own rules", () => {
  for (const [name, prompt, rule] of [
    ["state briefing", STATE_BRIEF_SYSTEM_PROMPT, "Do not suggest commands, restarts or changes"],
    ["environment brief", DIGEST_SYSTEM_PROMPT, "Use only what the records say"],
    ["suggested note", NOTE_SYSTEM_PROMPT, "Do not suggest commands, restarts or changes"],
    ["report restatement", DEFAULT_SYSTEM_PROMPT, "Do not invent kubectl flags"],
  ]) {
    assert.equal(prompt.endsWith(FRIENDLY_STYLE), true, `${name} ends with the style`);
    assert.equal(prompt.includes(rule), true, `${name} keeps: ${rule}`);
  }
  // The prompt that must answer in JSON does not, so nothing pulls it towards prose.
  assert.equal(TIDY_SYSTEM_PROMPT.includes("friendly"), false);
});
