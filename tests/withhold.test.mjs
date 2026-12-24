// Which text chat intake withholds. What the whole path writes is in
// chat-intake.test.mjs.

import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { claimText } from "../src/alert-sources.mjs";
import { previewOf } from "../src/chat-intake.mjs";
import { scrubText } from "../src/scrub.mjs";
import { oneLine } from "../src/webhooks.mjs";
import { AFTER_BEARER, credentialGuard, MAX_FIELD, WITHHELD } from "../src/withhold.mjs";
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
  // The clean text has the length it has alone. The sentence does not count.
  assert.equal(claimText(["word ".repeat(100), "--token\tx1"], guard, 240), `${"word ".repeat(48).trim()} ${WITHHELD}`);
  assert.equal(claimText(["password=abc", `${"D".repeat(160)}TAIL`], guard, 240), `${WITHHELD} ${"D".repeat(160)}TAIL`);
  assert.equal(claimText(["password=abc", "D".repeat(300)], guard, 240), `${WITHHELD} ${"D".repeat(240)}`);
  assert.equal(claimText(["a".repeat(100), "password=abc", "b".repeat(300)], guard, 240), `${"a".repeat(100)} ${WITHHELD} ${"b".repeat(139)}`);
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

test("withhold: a Bearer word stays only when it is in the list, and the guide has the same list", async () => {
  for (const word of AFTER_BEARER.filter((item) => item.length < 7)) {
    for (const text of [`no bearer ${word}`, `Bearer ${word} seen`, `the bearer ${word}, then`, `the bearer ${word}. Then`]) assert.equal(guard.holds(text), false, text);
    // As a header has it, at the end of the text, or in letters that ordinary text does not have.
    for (const text of [`Bearer ${word}`, ` bearer ${word}==`, `{"m":"Bearer ${word}"}`, `no bearer ${word}.`, `Bearer ${word}= seen`, `Bearer ${word.toUpperCase()} seen`, `Bearer ${word[0].toUpperCase()}${word.slice(1)} seen`]) assert.equal(guard.holds(text), true, text);
  }
  for (const sign of "-._~+/") for (const text of [`Bearer ${sign}`, `Bearer ${sign.repeat(40)} seen`, `Bearer ${sign}= seen`]) assert.equal(guard.holds(text), true, text);
  // A long run of signs does not hide what is behind it.
  assert.equal(guard.holds(`Bearer token${",".repeat(30)}x`), true);
  // A challenge has a name, an equals sign and a value in quotes.
  for (const kind of ["Bearer", "Basic"]) {
    for (const text of [`${kind} realm="kafka"`, `${kind} realm="the broker", charset="UTF-8"`, `see ${kind} realm="kafka". Next`]) for (const layer of layersOf(text)) assert.equal(guard.holds(layer), false, layer);
    for (const text of [`${kind} realm=`, `${kind} realm==`, `${kind} realm=""`, `${kind} realm="kafka`, `${kind} realm="kafka"x1`, `${kind} realm=kafka`]) assert.equal(guard.holds(text), true, text);
  }
  assert.equal(guard.holds("Bearer error=invalid_token"), true);
  for (const text of ["OAUTHBEARER +/+/", "OAUTHBEARER ErRoR==", "OAUTHBEARER=-._~+/"]) assert.equal(guard.holds(text), true, text);
  for (const word of ["x", "Q", "7", "a1", "is9", "ist", "abcdef", "toke", "tokenx", "ab.cd"]) assert.equal(guard.holds(`Bearer ${word}`), true, word);
  const guide = await readFile(new URL("../docs/chat-intake.md", import.meta.url), "utf8");
  assert.equal(guide.includes(AFTER_BEARER.map((word) => `\`${word}\``).join(", ")), true);
});

test("withhold: every pair of a short name and a short password is found after Basic", () => {
  const signs = ["", "a", "Z", "0", "-", "\u00e9", "ab", "x y", "name", "longer.name@example"];
  for (const name of signs) for (const password of signs) for (const kind of ["base64", "base64url"]) {
    const value = Buffer.from(`${name}:${password}`).toString(kind);
    // A colon alone is Og, which has no name and no password in it.
    for (const text of [`Basic ${value}`, `Basic ${value.replace(/=+$/, "")}.`]) assert.equal(guard.holds(text), true, `${name}:${password} ${text}`);
  }
  // Latin-1, also when the Base64 looks like a word, and UTF-8 that was cut anywhere after the colon.
  for (const name of ["h", "u", "ab"]) for (let code = 0xa1; code <= 0xff; code += 1) assert.equal(guard.holds(`Basic ${Buffer.from(`${name}:${String.fromCharCode(code)}`, "latin1").toString("base64").replace(/=+$/, "")}`), true, `${name} ${code}`);
  for (const pair of ["\u0446\u0435:\u043f\u0430\u0440\u043e\u043b\u044c", "\u7528\u6237:\u5bc6\u7801\u5bc6"]) {
    const value = Buffer.from(pair).toString("base64").replace(/=+$/, "");
    const from = Math.ceil((Buffer.from(pair).indexOf(":") + 1) * 4 / 3);
    for (let end = from; end <= value.length; end += 1) assert.equal(guard.holds(`Basic ${value.slice(0, end)}`), true, `${pair} ${end}`);
  }
  // Cut, in Latin-1, or with more behind it.
  for (const value of [Buffer.from("user1:\u00e9\u00e8x", "latin1").toString("base64"), Buffer.from("user1:secret").toString("base64").slice(0, 11), `${Buffer.from("user:secret1").toString("base64")}-_x`]) assert.equal(guard.holds(`Basic ${value}`), true, value);
});

test("withhold: the check is linear, and a field that is too long is not read", () => {
  for (const unit of ["https://", "a://b:c", "token ", "password=\"", "\\", "Basic ", "a", "a/", "\\u005c", "xoxb-", " ", "eyJaaaaaaaa.", "-eyJ", "_ey", "_ey.", "-e30", "ICAg", "_eyAg", "oauthbearer ", "oauthbearer:", "oauthbearer=a", "//a:b", "-----BEGIN ", "password*", "</a>", "token</a>", "-eyJhIjoxfQ", "-eyJhIjox.", "eyJ.", "basic basic ", "bearer bearer ", "--a", "--a ", "-", "://a:b", "a@", "://a:b@", "sk-", "-----BEGIN A", "[0;", "Basic dTpw", "bearer \"", "bearer token. ", "\"bearer token ", "bearer realm=\"", "bearer realm=\"a\" ", "oauthbearer + ", "oauthbearer +/", "\u0301"]) {
    const text = `${unit.repeat(Math.floor(MAX_FIELD / unit.length) - 1)}..`;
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
