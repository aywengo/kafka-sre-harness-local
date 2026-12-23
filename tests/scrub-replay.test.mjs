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
  const open = `{"password":"p\\"${MARKER}`;
  assert.equal(open.endsWith("}"), false);
  const withheld = scrubStructured(open);
  assert.equal(withheld, "[redacted]");
  assert.equal(withheld.includes(MARKER), false);
  const valid = scrubStructured(JSON.stringify({ password: `p"${MARKER}`, keep: "yes" }));
  const parsed = JSON.parse(valid);
  assert.equal(parsed.password, "[redacted]");
  assert.equal(parsed.keep, "yes");
});

test("camelCase credential keys are scrubbed and benign token names stay", () => {
  const projected = scrubProjection({
    dbPassword: "db-secret",
    accessToken: "access-secret",
    clientSecretValue: "client-secret",
    apiKey: "api-secret",
    authToken: "auth-secret",
    privateKey: "private-secret",
    clientSecret: "client-secret-2",
    refreshToken: "refresh-secret",
    sessionCookie: "cookie-secret",
    secretName: "visible-name",
    tokens: "not-a-secret",
    "token-expiry": "tomorrow",
  });
  const serial = JSON.stringify(projected);
  for (const secret of ["db-secret", "access-secret", "client-secret", "api-secret", "auth-secret", "private-secret", "client-secret-2", "refresh-secret", "cookie-secret"]) {
    assert.equal(serial.includes(secret), false, secret);
  }
  assert.equal(projected.dbPassword, "[redacted]");
  assert.equal(projected.accessToken, "[redacted]");
  assert.equal(projected.clientSecretValue, "[redacted]");
  assert.equal(projected.apiKey, "[redacted]");
  assert.equal(projected.authToken, "[redacted]");
  assert.equal(projected.privateKey, "[redacted]");
  assert.equal(projected.clientSecret, "[redacted]");
  assert.equal(projected.refreshToken, "[redacted]");
  assert.equal(projected.sessionCookie, "[redacted]");
  assert.equal(projected.secretName, "visible-name");
  assert.equal(projected.tokens, "not-a-secret");
  assert.equal(projected["token-expiry"], "tomorrow");
});

test("an id or name that holds a secret is not preserved", () => {
  const projected = scrubProjection({
    id: MARKER,
    name: PEM,
    role: "bearer hunter2token",
    toolCallId: "call-1",
    keep: "yes",
  });
  const serial = JSON.stringify(projected);
  assert.equal(serial.includes(MARKER), false);
  assert.equal(serial.includes("BEGIN RSA PRIVATE KEY"), false);
  assert.equal(serial.includes("hunter2token"), false);
  assert.equal(projected.toolCallId, "call-1");
  assert.equal(projected.keep, "yes");
});

test("a re-serialized JSON string that still carries a canary is withheld whole", () => {
  const original = JSON.stringify;
  JSON.stringify = (value, replacer, space) => {
    const serial = original(value, replacer, space);
    if (value && typeof value === "object" && !Array.isArray(value) && value.keep === "yes" && value.note === "plain") {
      return `{"keep":"yes","leak":"${MARKER}"}`;
    }
    return serial;
  };
  try {
    const scrubbed = scrubStructured(original({ note: "plain", keep: "yes" }));
    assert.equal(scrubbed, "[redacted]");
    assert.equal(scrubbed.includes(MARKER), false);
  } finally {
    JSON.stringify = original;
  }
});
