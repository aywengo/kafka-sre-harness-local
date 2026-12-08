import assert from "node:assert/strict";
import test from "node:test";
import { DEFAULT_SYSTEM_PROMPT } from "../src/llm.mjs";
import { NOTE_SYSTEM_PROMPT, DIGEST_SYSTEM_PROMPT, TIDY_SYSTEM_PROMPT } from "../src/dashboard.mjs";
import { STATE_BRIEF_SYSTEM_PROMPT } from "../src/state-brief.mjs";
import { FRIENDLY_STYLE, tidyBriefText } from "../src/style.mjs";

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
  assert.ok(FRIENDLY_STYLE.length < 1300, `it is ${FRIENDLY_STYLE.length} characters, small enough to send with every question to a small model`);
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
