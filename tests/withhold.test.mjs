// Which text chat intake withholds. What the whole path writes is in
// chat-intake.test.mjs.

import assert from "node:assert/strict";
import test from "node:test";
import { claimText } from "../src/alert-sources.mjs";
import { previewOf } from "../src/chat-intake.mjs";
import { scrubText } from "../src/scrub.mjs";
import { oneLine } from "../src/webhooks.mjs";
import { credentialGuard, MAX_FIELD, WITHHELD } from "../src/withhold.mjs";
import { BEFORE, BESIDE, BETWEEN, CLEAN, FEW, FORMS, layersOf } from "./fixtures/scrub/credential-forms.mjs";

const guard = credentialGuard();

test("withhold: every form alone in a field is found, raw and in one, two and three layers of JSON", () => {
  const missed = [];
  for (const [index, form] of FORMS.entries()) {
    // Every form at the start of a field, and after each of the others in turn.
    for (const before of new Set(["", BEFORE[index % BEFORE.length], BEFORE[(index * 7 + 3) % BEFORE.length]])) {
      for (const text of layersOf(`${before}${form}`)) if (!guard.holds(text)) missed.push(text);
    }
  }
  assert.equal(FORMS.length > 14_000, true);
  assert.deepEqual(missed.slice(0, 20), []);
});

test("withhold: a form beside another setting is found, whichever comes first", () => {
  const missed = [];
  for (const [index, form] of [...FEW, ...FORMS.filter((_, at) => at % 97 === 0)].entries()) {
    for (const beside of BESIDE) {
      const between = BETWEEN[index % BETWEEN.length];
      for (const raw of [`${beside}${between}${form}`, `${form}${between}${beside}`]) {
        for (const text of layersOf(raw, 2)) if (!guard.holds(text)) missed.push(text);
      }
    }
  }
  assert.deepEqual(missed.slice(0, 20), []);
});

test("withhold: a text without a credential stays, and so does the sentence itself", () => {
  for (const text of [...CLEAN, WITHHELD]) for (const layer of layersOf(text)) assert.equal(guard.holds(layer), false, layer);
  assert.equal(scrubText(WITHHELD), WITHHELD);
  assert.equal(oneLine(WITHHELD, WITHHELD.length), WITHHELD);
});

test("withhold: the value of a configured credential is found whatever it looks like", () => {
  for (const value of ["pw", "demo word", "a\"b\\c", "x&y/z", "ends with\\", "\u00fc\ud800", "\ufb01le"]) {
    const own = credentialGuard([` ${value} `, undefined, "", 5]);
    for (const text of layersOf(`Lag on ${value} now`)) assert.equal(own.holds(text), true, JSON.stringify(text));
    if (value.isWellFormed()) assert.equal(own.holds(`see https://a.example/${encodeURIComponent(value)}`), true, value);
    assert.equal(own.holds("Lag on orders"), false);
  }
});

test("withhold: characters that do not show, other widths and escapes do not hide a name", () => {
  for (const text of [
    "pass\u200bword=x1", "pass\ufe0fword: x1", "to\u3164ken=x1", "\uff50\uff41\uff53\uff53\uff57\uff4f\uff52\uff44: x1", "password\uff1a x1", "--client\u200b-key x1",
    "{\"m\":\"\\u0070assword=x1\"}", "{\"m\":\"password\\u003dx1\"}", "{\"m\":\"https:\\/\\/user:pw@db.example\"}",
  ]) assert.equal(guard.holds(text), true, JSON.stringify(text));
});

test("withhold: a claim keeps the fields without a credential and never cuts the sentence", () => {
  const link = "Lag is high, see https://grafana.example.com/d/abc?orgId=1 for more";
  assert.equal(claimText(["Lag", link], guard, 240), "Lag Lag is high, see [link removed] for more");
  assert.equal(claimText(["password=x1", link], guard, 240), `${WITHHELD} Lag is high, see [link removed] for more`);
  const long = claimText(["word ".repeat(100), "--token\tx1"], guard, 240);
  assert.equal(long.startsWith("word word ") && long.endsWith(` word ${WITHHELD}`) && long.length <= 240, true, long);
  assert.equal(claimText(["password=x1", "token: x2"], guard, 240), `${WITHHELD} ${WITHHELD}`);
  assert.equal(claimText(["password=x1"], guard, 80), WITHHELD);
  // The name ends one field and the value is the next one.
  assert.equal(claimText(["the password:", "x1"], guard, 240), WITHHELD);
  // The check comes before the cut.
  assert.equal(claimText([`${"word ".repeat(100)}password=x1`], guard, 240), WITHHELD);
  assert.equal(claimText([undefined, 5, " "], guard, 240), "");
});

test("withhold: a preview goes as a whole, also for a word that only names a credential", () => {
  assert.equal(previewOf("Lag on orders, see https://a.example/x"), "Lag on orders, see [link removed]");
  for (const text of ["rotate the token soon", "the kubeconfig is old", "API  key", `${"x ".repeat(15_000)}password`]) assert.equal(previewOf(text), WITHHELD, text.slice(0, 30));
  assert.equal(previewOf("see https:\\u002f\\u002fa.example\\u002fx?sig=1 now"), "see [link removed] now");
  assert.equal(previewOf("Lag on hunter", credentialGuard(["hunter"])), WITHHELD);
});

test("withhold: the check is linear, and a field that is too long is not read", () => {
  for (const unit of ["https://", "a://b:c", "token ", "password=\"", "\\", "Basic ", "a", "a/", "\\u005c", "xoxb-", " ", "eyJaaaaaaaa.", "bearer \"", "\u0301"]) {
    const text = unit.repeat(Math.floor(MAX_FIELD / unit.length));
    const from = performance.now();
    guard.holds(text, /never this/);
    assert.equal(performance.now() - from < 2_000, true, unit);
  }
  for (const start of ["basic", "bearer", "basic '", "bearer '", "token", "--token", "://a:", "://", "sk-", "\u001b["]) {
    for (const space of [" ", "\n", "a", "a "]) {
      const from = performance.now();
      guard.holds(`${start}${space.repeat(90_000)}x`, /never this/);
      assert.equal(performance.now() - from < 2_000, true, start);
    }
  }
  assert.equal(guard.holds("a".repeat(MAX_FIELD)), false);
  assert.equal(guard.holds("a".repeat(MAX_FIELD + 1)), true);
});
