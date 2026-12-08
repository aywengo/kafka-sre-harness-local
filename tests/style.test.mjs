import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { DEFAULT_SYSTEM_PROMPT } from "../src/llm.mjs";
import { NOTE_SYSTEM_PROMPT, DIGEST_SYSTEM_PROMPT, TIDY_SYSTEM_PROMPT } from "../src/dashboard.mjs";
import { STATE_BRIEF_SYSTEM_PROMPT } from "../src/state-brief.mjs";
import { BANNED_WORDS, BRIEF_STYLE, FRIENDLY_STYLE, markdownParagraphs, renderBriefHtml, tidyBriefText } from "../src/style.mjs";
import { JOURNAL_ALL_PROMPT, JOURNAL_ENVIRONMENT_PROMPT } from "../src/journal.mjs";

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
    const style = name.endsWith("brief") || name === "state briefing" ? BRIEF_STYLE : FRIENDLY_STYLE;
    assert.equal(prompt.endsWith(style), true, `${name} ends with the style`);
    assert.equal(prompt.includes(rule), true, `${name} keeps: ${rule}`);
  }
  // The prompt that must answer in JSON does not, so nothing pulls it towards prose.
  assert.equal(TIDY_SYSTEM_PROMPT.includes("friendly"), false);
});

test("a briefing's text is tidied, and a wall of sentences is put one to a line, but text with its own breaks is left alone", () => {
  // Line endings, trailing spaces and runs of blank lines.
  assert.equal(tidyBriefText("stg needs a look.   \r\nprod is fine.\r\n\r\n\r\n\r\nQuiet elsewhere.  \n"), "stg needs a look.\nprod is fine.\n\nQuiet elsewhere.");
  assert.equal(tidyBriefText("  one\n\n\n\ntwo  "), "one\n\ntwo");
  assert.equal(tidyBriefText(""), "");
  assert.equal(tidyBriefText(undefined), "");

  // The model's own layout is kept, however it is laid out.
  const own = "Stg needs a look first.\n\nProd is healthy. Dev is quiet.\nLab was not checked.";
  assert.equal(tidyBriefText(own), own);

  // One block of three sentences or more is split, one sentence to a line.
  assert.equal(tidyBriefText("Stg needs a look first. Three connectors fail the same way. Prod is healthy. Dev is quiet."), "Stg needs a look first.\nThree connectors fail the same way.\nProd is healthy.\nDev is quiet.");
  // Fewer than three, and a full stop that is not the end of a sentence, are left.
  assert.equal(tidyBriefText("Stg needs a look. Prod is healthy."), "Stg needs a look. Prod is healthy.");
  const versions = "Kafka 4.0.0 runs on stg. The broker is at 80.5% free. everything else is quiet. See broker-0.";
  assert.equal(tidyBriefText(versions), "Kafka 4.0.0 runs on stg.\nThe broker is at 80.5% free. everything else is quiet.\nSee broker-0.", "a number's dot and a lower-case start do not split");
  assert.equal(tidyBriefText("Is stg ok? Yes it is! Nothing else to say. Done."), "Is stg ok?\nYes it is!\nNothing else to say.\nDone.");
});

test("a briefing is shown as headings, bullets, bold and paragraphs, and nothing the model wrote becomes markup", () => {
  assert.equal(
    renderBriefHtml("## stg\nTwo **connectors** fail.\nNot read since 09:00.\n\n- `a-1` is down\n- b-2 is down\n\n### prod\nHealthy."),
    "<h4>stg</h4><p>Two <strong>connectors</strong> fail.<br>Not read since 09:00.</p><ul><li><code>a-1</code> is down</li><li>b-2 is down</li></ul><h4>prod</h4><p>Healthy.</p>",
  );
  assert.equal(renderBriefHtml('<script>alert(1)</script> **<img src=x onerror=y>**'), "<p>&lt;script&gt;alert(1)&lt;/script&gt; <strong>&lt;img src=x onerror=y&gt;</strong></p>");
  assert.equal(renderBriefHtml("a & \"b\""), "<p>a &amp; &quot;b&quot;</p>");
  assert.equal(renderBriefHtml(""), "");
  assert.equal(renderBriefHtml(undefined), "");
});

test("for Markdown, each line becomes a paragraph, so the file reads as the page does", () => {
  assert.equal(markdownParagraphs("one\ntwo\nthree"), "one\n\ntwo\n\nthree");
  assert.equal(markdownParagraphs("one\n\ntwo\nthree"), "one\n\ntwo\n\nthree", "a blank line already there is not doubled");
  assert.equal(markdownParagraphs("one line"), "one line");
  assert.equal(markdownParagraphs(""), "");
  assert.equal(markdownParagraphs("a\nb\n"), "a\n\nb\n", "a final newline is left");
});

test("the briefings the dashboard shows ask for Markdown, the journal asks for paragraphs, and the others do neither", () => {
  for (const [name, prompt] of [["state briefing", STATE_BRIEF_SYSTEM_PROMPT], ["environment brief", DIGEST_SYSTEM_PROMPT]]) {
    assert.match(prompt, /## heading/, name);
    assert.match(prompt, /never write one block of text/, name);
    assert.equal(prompt.endsWith(BRIEF_STYLE), true, `${name} ends with the brief style`);
    assert.equal(/bold text and headings/.test(prompt), false, `${name} is not told to leave out what it is asked to use`);
  }
  for (const [name, prompt] of [["journal, one environment", JOURNAL_ENVIRONMENT_PROMPT], ["journal, all", JOURNAL_ALL_PROMPT]]) {
    assert.match(prompt, /blank line between paragraphs/, name);
    assert.match(prompt, /never one block of text/, name);
    assert.equal(prompt.endsWith(FRIENDLY_STYLE), true, `${name} still ends with the style`);
  }
  assert.match(STATE_BRIEF_SYSTEM_PROMPT, /the environment that needs attention most gets a section of its own headed by its name, then one short line for each of the others/);
  assert.match(STATE_BRIEF_SYSTEM_PROMPT, /at most eight short sentences/, "the limit is still there");
  assert.match(DIGEST_SYSTEM_PROMPT, /at most six sentences/);
  assert.match(JOURNAL_ENVIRONMENT_PROMPT, /At most six sentences, in short paragraphs: one for what came up and what cleared/);
  assert.match(JOURNAL_ALL_PROMPT, /a short line for each environment where something happened, the quiet ones together on the last line/);
  // A note is one paragraph, and a report's restatement is not a briefing: neither is told to make paragraphs.
  assert.equal(/blank line/.test(NOTE_SYSTEM_PROMPT) || /blank line/.test(DEFAULT_SYSTEM_PROMPT), false);
});
