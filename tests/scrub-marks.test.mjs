// The scrubber marks what every rule finds in one text and hides all of it. The
// scrubber of 0.4.0 is kept in fixtures/scrub, so the two can be compared.

import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { addAgentNote } from "../src/memory.mjs";
import { redactSecrets, scrubText } from "../src/scrub.mjs";
import * as before from "./fixtures/scrub/scrub-0.4.0.mjs";
import { markersIn, randomTexts, REVIEW_EXAMPLES } from "./fixtures/scrub/random-text.mjs";

const JWT = "eyJhbGciOiJI.eyJzdWIiOiIx.c2lnbmF0dXJl";

test("every example of the reviews is hidden, alone and in an agent note, and a second scrub changes nothing", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "ksre-scrub-marks-"));
  try {
    for (const [index, text] of REVIEW_EXAMPLES.entries()) {
      const out = scrubText(text);
      assert.equal(out.includes("BOUNDARY"), false, `${text} -> ${out}`);
      assert.equal(scrubText(out), out, text);
      const memory = path.join(dir, String(index));
      await addAgentNote(memory, `Seen: ${text}`, new Date("2026-12-12T08:00:00Z"));
      const note = await readFile(path.join(memory, "agent.md"), "utf8");
      assert.match(note, /Seen: /);
      assert.equal(note.includes("BOUNDARY"), false, note);
    }
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("no random text keeps a marker that 0.4.0 hides, and a second scrub changes nothing", () => {
  const next = randomTexts(20261223);
  let hidden = 0;
  for (let i = 0; i < 40_000; i += 1) {
    const text = next();
    for (const [now, then] of [[scrubText, before.scrubText], [redactSecrets, before.redactSecrets]]) {
      const out = now(text);
      const old = markersIn(then(text));
      for (const marker of markersIn(out)) if (!old.has(marker)) assert.fail(`${now.name} keeps ${marker}: ${JSON.stringify(text)} -> ${JSON.stringify(out)}`);
      if (now(out) !== out) assert.fail(`${now.name} is not stable: ${JSON.stringify(text)} -> ${JSON.stringify(out)}`);
      hidden += old.size - markersIn(out).size;
    }
  }
  // The set is not one that both hide in the same way.
  assert.ok(hidden > 1_000, `${hidden}`);
});

test("a closed value leaves the rest of its line, also in JSON and in JSON inside a string", () => {
  const rest = { secretName: "my-ca", reason: "Not ready yet", pod: "demo-broker-0", broker: 1, UnderReplicatedPartitions: 3 };
  const tail = JSON.stringify(rest).slice(1);
  const said = JSON.stringify({ secret: "a BOUNDARY", ...rest });
  assert.equal(scrubText(said), `{"secret":[redacted],${tail}`);
  assert.equal(scrubText(JSON.stringify(rest)), JSON.stringify(rest));
  let nested = said;
  let value = '"a BOUNDARY"';
  for (let depth = 0; depth < 3; depth += 1) {
    nested = JSON.stringify(nested);
    value = JSON.stringify(value).slice(1, -1);
    const text = `status failed: ${nested} on listener 9093`;
    assert.ok(text.includes(value));
    assert.equal(scrubText(text), text.replace(value, "[redacted]"));
  }
  assert.equal(scrubText('{"authorization":"Digest a BOUNDARY","pod":"demo-0"}'), '{"authorization":"[redacted]","pod":"demo-0"}');
  assert.equal(scrubText('login password="a BOUNDARY" failed on pod demo-0'), "login password=[redacted] failed on pod demo-0");
  assert.equal(scrubText('password="a \\"BOUNDARY\\" b" on demo-0'), "password=[redacted] on demo-0");
  // A flag inside a compact JSON string, also when the text is scrubbed twice.
  const flag = `{"msg":"failed: tool --token='a BOUNDARY'",${tail}`;
  assert.equal(scrubText(flag), `{"msg":"failed: tool --token=[redacted] ",${tail}`);
  assert.equal(scrubText(scrubText(flag)), scrubText(flag));
  // A backslash at the end of a value, at each depth.
  let ends = `{"password":"BOUNDARY\\\\",${tail}`;
  assert.equal(scrubText(ends), `{"password":[redacted],${tail}`);
  ends = JSON.stringify(ends);
  assert.equal(scrubText(ends), JSON.stringify(`{"password":"X",${tail}`).replace('\\"X\\"', "[redacted]"));
  // This quote closes the string that the name is the end of. It opens no value.
  assert.equal(scrubText('url="jdbc:demo;password=" pod demo-0 not ready'), 'url="jdbc:demo;password=" pod demo-0 not ready');
});

test("the rest of a line goes when a value opens a quote that is not closed there, or for a private key with no end", () => {
  assert.equal(scrubText('login password="a BOUNDARY pod\nnext line'), "login password=[redacted]\nnext line");
  assert.equal(scrubText("tool --token 'a BOUNDARY pod\nnext line"), "tool --token [redacted]\nnext line");
  assert.equal(scrubText('"a" password="a BOUNDARY'), '"a" password=[redacted]');
  const begin = "-----BEGIN PRIVATE KEY-----";
  assert.equal(scrubText(`x ${begin}\\nBOUNDARY\\nBOUNDARY\nnext line`), "x [redacted]\nnext line");
  assert.equal(scrubText(`{"key":"${begin}\\nBOUNDARY","pod":"demo-0"}`), '{"key":"[redacted]","pod":"demo-0"}');
  assert.equal(scrubText(`${begin}\nabc\n-----END PRIVATE KEY----- pod demo-0`), "[redacted] pod demo-0");
});

test("harmless text that only looks like a name or a quote is left alone", () => {
  for (const text of [
    'Secret "demo-cluster-ca-cert" was not found', "don't restart demo-0", '{"tokens":5,"maxTokens":400,"secretRef":{"name":"my-ca"}}',
    '{\\"secretName\\":\\"my-ca\\",\\"tokenTtl\\":3600}', "the password is set", "authorization failed for User:demo", '"token", "pod"',
    'say "hello" --tail 5 "demo-0"', "-----BEGIN CERTIFICATE REQUEST", "a \\\" b", "password", "--token", 'password="', "[redacted]", "password=[redacted] pod=demo-0",
  ]) assert.equal(scrubText(text), text);
});

test("a JSON Web Token is found at the start of a part or after a dash", () => {
  assert.equal(redactSecrets(`a ${JWT} b`), "a [redacted] b");
  assert.equal(redactSecrets(`x-${JWT}.more`), "x-[redacted].more");
  for (const text of [`x${JWT}`, `x_${JWT}`, "eyJshort.eyJzdWIiOiIx.c2lnbmF0"]) assert.equal(redactSecrets(text), text);
});

test("the scrubber stays linear when names, quotes and backslashes repeat", () => {
  const n = 100_000;
  for (const piece of ['password="', "password='a\"", '--token "', "--token=", 'password="a"b', '\\"token\\":\\"', '"', "\\", '\\"', "password=[redacted]", "authorization: ", "authorization:",
    "-----BEGIN PRIVATE KEY-----", "-----BEGIN PRIVATE KEY-----\n", "eyJaaaaaaaa.", "wss://", "token= ", 'token="\n', "secret:'x' ", "--token a ", `password=${"\\".repeat(9)}"`]) {
    const text = piece.repeat(Math.ceil(n / piece.length));
    const from = performance.now();
    scrubText(text);
    const took = performance.now() - from;
    assert.ok(took < 1_000, `${Math.round(took)} ms for ${JSON.stringify(piece)}`);
  }
  // Runs of backslashes of every length up to the limit and past it.
  const runs = Array.from({ length: 440 }, (_, i) => `password=${"\\".repeat(i)}"`).join("");
  const from = performance.now();
  scrubText(runs);
  assert.ok(performance.now() - from < 1_000);
});
