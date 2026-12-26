// The scrubber marks what every rule finds in one text and hides all of it. The
// scrubber of 0.4.0 is kept in fixtures/scrub, so the two can be compared.

import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { addAgentNote } from "../src/memory.mjs";
import { holdsClearCredential, redactSecrets, scrubText } from "../src/scrub.mjs";
import * as before from "./fixtures/scrub/scrub-0.4.0.mjs";
import { markersIn, randomTexts, reasonsToHide, REVIEW_EXAMPLES } from "./fixtures/scrub/random-text.mjs";
import { AMBIGUOUS, twoSettings } from "./fixtures/scrub/two-settings.mjs";

const JWT = "eyJhbGciOiJI.eyJzdWIiOiIx.c2lnbmF0dXJl";

test("every example of the reviews is hidden, alone and in an agent note, and a second scrub changes nothing", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "ksre-scrub-marks-"));
  try {
    for (const [index, text] of REVIEW_EXAMPLES.entries()) {
      const out = scrubText(text);
      assert.equal(out.includes("BOUNDARY"), false, `${text} -> ${out}`);
      assert.equal(scrubText(out), out, text);
      const memory = path.join(dir, String(index));
      const pasted = `Seen: ${text}`;
      if (holdsClearCredential(pasted)) {
        await assert.rejects(() => addAgentNote(memory, pasted, new Date("2026-12-12T08:00:00Z")), /not saved because it contains a credential/);
        continue;
      }
      await addAgentNote(memory, pasted, new Date("2026-12-12T08:00:00Z"));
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

test("round 5, B1: a flag, a name or a link inside a closed value does not take the fields after it", async () => {
  const tail = '"pod":"p","status":"down"}';
  const both = [
    ["{\"cmd\":\"tool --token 'foo --password BOUNDARY'\",", "{\"cmd\":\"tool --token [redacted] \","],
    ["{\"cmd\":\"can't run tool --token 'foo --password BOUNDARY'\",", "{\"cmd\":\"can't run tool --token [redacted] \","],
    ["{\"cmd\":\"tool --token 'foo --password=\\\"BOUNDARY'\",", "{\"cmd\":\"tool --token [redacted] \","],
    ["{\"cmd\":\"tool --token 'https://hooks.slack.com/BOUNDARY'\",", "{\"cmd\":\"tool --token [redacted] \","],
    ["{\"cmd\":\"tool --token 'https://a:BOUNDARY'\",\"mail\":\"x@h\",", "{\"cmd\":\"tool --token [redacted] \",\"mail\":\"x@h\","],
    ["{\"cmd\":\"tool --token=x,--password BOUNDARY\",", "{\"cmd\":\"tool --token=[redacted] [redacted] \","],
  ];
  const free = [
    ["{\"cmd\":\"tool password='foo token=\\\"BOUNDARY'\",", "{\"cmd\":\"tool password=[redacted]\","],
    ["{\"cmd\":\"tool authorization='foo token=\\\"BOUNDARY'\",", "{\"cmd\":\"tool authorization='[redacted]'\","],
    ["{\"cmd\":\"x\"} authorization='foo --token BOUNDARY' {", "{\"cmd\":\"x\"} authorization=[redacted] {"],
  ];
  const dir = await mkdtemp(path.join(tmpdir(), "ksre-scrub-fields-"));
  try {
    for (const [index, [text, out]] of [...both, ...free].entries()) {
      for (const scrub of index < both.length ? [scrubText, redactSecrets] : [scrubText]) {
        const once = scrub(`${text}${tail}`);
        assert.equal(once, `${out}${tail}`, scrub.name);
        assert.equal(scrub(once), once);
      }
      const memory = path.join(dir, String(index));
      const pasted = `${text}${tail}`;
      if (holdsClearCredential(pasted)) {
        await assert.rejects(() => addAgentNote(memory, pasted, new Date("2026-12-12T08:00:00Z")), /not saved because it contains a credential/);
      } else {
        await addAgentNote(memory, pasted, new Date("2026-12-12T08:00:00Z"));
        const note = await readFile(path.join(memory, "agent.md"), "utf8");
        assert.ok(note.includes(`${out}${tail}`), note);
      }
    }
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("round 5, B1: what random texts lose and 0.4.0 keeps has one of the accepted reasons", () => {
  for (const [fields, count] of [[true, 20_000], [false, 10_000]]) {
    const next = randomTexts(20261224, { fields });
    const seen = {};
    let shown = 0;
    for (let i = 0; i < count; i += 1) {
      const text = next();
      for (const [now, then] of [[scrubText, before.scrubText], [redactSecrets, before.redactSecrets]]) {
        const out = now(text);
        const kept = markersIn(out);
        const old = markersIn(then(text));
        for (const marker of kept) assert.ok(old.has(marker), `${now.name} keeps ${marker}: ${JSON.stringify(text)}`);
        assert.equal(now(out), out);
        const lost = [...old].filter((marker) => !kept.has(marker));
        if ([...kept].some((marker) => marker.startsWith("DIAG"))) shown += 1;
        if (lost.length === 0) continue;
        const places = reasonsToHide(text, { free: now === scrubText });
        for (const marker of lost) {
          const at = text.indexOf(marker);
          const place = places.find(([from, to]) => from <= at && at + marker.length <= to);
          if (!place) assert.fail(`${now.name} loses ${marker}: ${JSON.stringify(text)} -> ${JSON.stringify(out)}`);
          seen[place[2]] = (seen[place[2]] ?? 0) + 1;
        }
      }
    }
    // Both kinds of loss are in the set, and most texts with fields still show some.
    assert.ok(seen["value of a secret name"] > 1_000 && seen["a quote that is not closed on the line"] > 500, JSON.stringify(seen));
    if (fields) assert.ok(shown > count, `${shown}`);
  }
});

test("round 6: two settings side by side, each in its own quotes, lose both secrets and keep the field after them", () => {
  let count = 0;
  for (const { text, flags } of twoSettings()) {
    for (const scrub of flags ? [scrubText, redactSecrets] : [scrubText]) {
      const out = scrub(text);
      count += 1;
      if (out.includes("BOUNDARY") || !out.includes(" pod=p") || scrub(out) !== out) assert.fail(`${scrub.name}: ${text} -> ${out}`);
    }
  }
  assert.equal(count, 262_080);
  // More quotes that end a string, where the next value has the same quotes.
  for (const q of ['"', "'"]) for (const text of [
    `url=${q}jdbc:demo;password=${q}password=${q}foo BOUNDARY${q} pod=p`,
    `url=${q}jdbc:demo;password=${q}?token: ${q}foo BOUNDARY${q} pod=p`,
    `url=f${q}jdbc:demo;password=${q}: password=${q}foo BOUNDARY${q} pod=p`,
    `${q}password=${q}: ${q}foo BOUNDARY${q} pod=p`,
    `${q}password=${q}: ${q === "'" ? '"' : "'"}foo BOUNDARY${q === "'" ? '"' : "'"} pod=p`,
    `${q}authorization=${q}: ${q === "'" ? '"' : "'"}foo BOUNDARY${q === "'" ? '"' : "'"} pod=p`,
    `url=${q}a;password=${q}: url=${q}b;token=${q}. secret=${q}foo BOUNDARY${q} pod=p`,
  ]) {
    const out = scrubText(text);
    assert.equal(out.includes("BOUNDARY"), false, out);
    assert.match(out, / pod=p$/);
    assert.equal(scrubText(out), out);
  }
});

test("round 6: an agent note keeps no second secret, and keeps the field after it", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "ksre-scrub-two-"));
  try {
    let index = 0;
    for (const { text, first, second, separator } of twoSettings()) {
      // One name of each kind, with a separator that was broken and one that was not.
      if (![":", ". ", ","].includes(separator) || first.kind === "plain" || !/^(?:password=|authorization: |--token )/.test(second.make('"'))) continue;
      const memory = path.join(dir, String(index += 1));
      if (holdsClearCredential(text)) {
        await assert.rejects(() => addAgentNote(memory, text, new Date("2026-12-12T08:00:00Z")), /not saved because it contains a credential/);
        continue;
      }
      await addAgentNote(memory, text, new Date("2026-12-12T08:00:00Z"));
      const note = await readFile(path.join(memory, "agent.md"), "utf8");
      if (note.includes("BOUNDARY") || !note.includes(" pod=p")) assert.fail(`${text} -> ${note}`);
    }
    assert.ok(index > 1_000, `${index}`);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("round 6: what is left out as ambiguous behaves as the list says", () => {
  for (const { text, shows, hides = "BOUNDARY", lost = false } of AMBIGUOUS) {
    const out = scrubText(text);
    assert.equal(out.includes(hides), false, out);
    if (shows) assert.ok(out.includes(shows), out);
    if (text.includes("pod=p")) assert.equal(out.includes("pod=p"), !lost, out);
    assert.equal(scrubText(out), out);
  }
});

test("round 5: a quote before a tag end or a separator can close its string, so the next name is read too", () => {
  assert.equal(scrubText('<ds url="jdbc:h;password="/><ds token="BOUNDARY CC"/> pod=p'), '<ds url="jdbc:h;password=[redacted]/> pod=p');
  assert.equal(scrubText('url="demo;password="&token="BOUNDARY CC" on p'), 'url="demo;password=[redacted] on p');
  assert.equal(scrubText("can't read --token '/run/x --password BOUNDARY' on p"), "can't read --token [redacted] on p");
  // The apostrophe in "can't" begins no string, so this value is closed.
  assert.equal(scrubText(`can't password='<a --token "BOUNDARY' pod=p st=q`), "can't password=[redacted] pod=p st=q");
  assert.equal(scrubText("can't log in with password='&BB BOUNDARY"), "can't log in with password=[redacted]");
  // 0.4.0 hides the quote after abc. The next string is still a string.
  assert.equal(scrubText('-H "x --token abc" "secret=" pod=p'), '-H "x --token [redacted] "secret=" pod=p');
  assert.equal(scrubText('"a" password=")x BOUNDARY'), '"a" password=[redacted]');
  // 0.4.0 hides the quote that begins the string, so the one that closes it goes too.
  assert.equal(scrubText('https://hooks.slack.com/x,"name secret=" pod=p'), "[redacted] secret=[redacted] pod=p");
  // The check for lost text gives no reason for what is no secret.
  for (const text of ["tool --max-tokens DIAG1END", "tool --tokens DIAG1END", 'url="demo;password=" pod=DIAG1END']) {
    const at = text.indexOf("DIAG1END");
    assert.equal(reasonsToHide(text).some(([from, to]) => from <= at && to > at), false, text);
    assert.equal(scrubText(text), text);
  }
});

test("round 5: a text that still changes after twelve rounds is replaced as a whole", () => {
  const nested = (depth) => {
    const quotes = Array.from({ length: depth }, (_, i) => (i % 2 ? "'" : '"'));
    return `${quotes.map((quote) => `wss://${quote}`).join("")}wss://u:p@${quotes.map((quote) => `${quote === '"' ? "'" : '"'}u:p@`).join("")}`;
  };
  const around = (depth) => `broker 3 not ready\n${nested(depth)}\npod demo-0 crashed`;
  assert.match(scrubText(around(4)), /^broker 3 not ready\n.*\npod demo-0 crashed$/);
  assert.equal(scrubText(around(14)), "[redacted]");
  assert.equal(redactSecrets(around(14)), "[redacted]");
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
