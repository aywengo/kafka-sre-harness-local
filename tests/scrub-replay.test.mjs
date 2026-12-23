import assert from "node:assert/strict";
import test from "node:test";
import { SCRUB_DEPTH_CAP, payloadStillSecret, scrubProjection, scrubStructured } from "../src/scrub.mjs";

const MARKER = "SYNTHETIC-SECRET-MARKER-abc-123";
const PEM = "-----BEGIN RSA PRIVATE KEY-----\nMIIB\n-----END RSA PRIVATE KEY-----";

test("scrubProjection redacts non-canary secrets and keeps ids", () => {
  const projected = scrubProjection({
    role: "assistant",
    id: "call-1",
    toolCallId: "call-1",
    name: "check_config",
    bearer: "abcdefghijklmnop",
    note: `Authorization: Bearer abcdefghijklmnop ${PEM}`,
    flag: "kubectl --token hunter2 get pods",
    nested: JSON.stringify({ token: "hunter2", id: "row-1", name: "kept" }),
  });
  const serial = JSON.stringify(projected);
  assert.equal(projected.role, "assistant");
  assert.equal(projected.id, "call-1");
  assert.equal(projected.toolCallId, "call-1");
  assert.equal(projected.name, "check_config");
  assert.equal(projected.bearer, "[redacted]");
  assert.equal(serial.includes("hunter2"), false);
  assert.equal(serial.includes("abcdefghijklmnop"), false);
  assert.equal(serial.includes("BEGIN RSA PRIVATE KEY"), false);
  assert.equal(serial.includes(MARKER), false);
  const inner = JSON.parse(projected.nested);
  assert.equal(inner.token, "[redacted]");
  assert.equal(inner.id, "row-1");
  assert.equal(inner.name, "kept");
  assert.equal(JSON.parse(JSON.stringify(inner)).token, "[redacted]");
});

test("a canary suffix in a key or a value does not leave a tail", () => {
  const projected = scrubProjection({
    [`prefix-${MARKER}`]: "visible",
    note: `see ${MARKER} tail`,
    tokens: "not-a-secret-key",
    secretName: "visible-name",
    "token-expiry": "tomorrow",
  });
  const serial = JSON.stringify(projected);
  assert.equal(serial.includes(MARKER), false);
  assert.equal(serial.includes("-123"), false);
  assert.equal(projected.tokens, "not-a-secret-key");
  assert.equal(projected.secretName, "visible-name");
  assert.equal(projected["token-expiry"], "tomorrow");
  assert.equal(payloadStillSecret(projected), false);
});

test("scrubProjection does not throw on a cycle or a deep tree", () => {
  const cycle = { role: "assistant", id: "m1", password: "hunter2" };
  cycle.self = cycle;
  const scrubbed = scrubProjection(cycle);
  assert.equal(scrubbed.password, "[redacted]");
  assert.equal(scrubbed.id, "m1");
  assert.equal(scrubbed.self, "[redacted]");
  assert.equal(JSON.stringify(scrubbed).includes("hunter2"), false);

  let deep = { password: "hunter2" };
  for (let i = 0; i < 4000; i += 1) deep = { child: deep };
  let projected;
  assert.doesNotThrow(() => { projected = scrubProjection(deep); });
  assert.equal(JSON.stringify(projected).includes("hunter2"), false);
  assert.equal(SCRUB_DEPTH_CAP < 4000, true);

  let atCap = { token: "hunter2" };
  for (let i = 0; i < SCRUB_DEPTH_CAP; i += 1) atCap = { child: atCap };
  assert.equal(JSON.stringify(scrubStructured(atCap)).includes("hunter2"), false);
});

test("a broken JSON string is withheld instead of leaking an escaped secret", () => {
  const broken = `{"password":"p\\"${MARKER}}`;
  const scrubbed = scrubProjection({ arguments: broken });
  assert.equal(scrubbed.arguments, "[redacted]");
  assert.equal(JSON.stringify(scrubbed).includes(MARKER), false);
  const valid = scrubStructured(JSON.stringify({ password: `p"${MARKER}`, keep: "yes" }));
  const parsed = JSON.parse(valid);
  assert.equal(parsed.password, "[redacted]");
  assert.equal(parsed.keep, "yes");
});
