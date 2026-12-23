import assert from "node:assert/strict";
import test from "node:test";
import writeGate from "../.pi/extensions/write-gate.js";
import { SCRUB_DEPTH_CAP, payloadStillSecret, scrubProjection, scrubStructured } from "../src/scrub.mjs";

function scrubHooks() {
  const handlers = {};
  writeGate({ on(name, fn) { handlers[name] = fn; } }, { now: new Date("2026-12-02T00:00:00Z") });
  return handlers;
}

function bothHooks(messages) {
  const handlers = scrubHooks();
  return {
    context: handlers.context({ messages }).messages,
    before_provider_request: handlers.before_provider_request({ payload: { messages } }).messages,
  };
}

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

test("ordinary bracket text passes through both hooks and incomplete secret JSON is withheld", () => {
  const lines = [
    "[2026-12-23 10:00:01,123] WARN [ReplicaFetcher replicaId=1, leaderId=2] Error in response (kafka.server.ReplicaFetcherThread)",
    "[INFO] topic orders has 12 partitions",
    "[note] check lag on orders",
    "{{ .Values.x }} is the helm template I mean",
  ];
  const inline = "[INFO] password=hunter2 on orders";
  const incomplete = [
    '{"password":"hunter2","a":',
    '[{"token":"abc12345',
    `{"password":"p\\"${MARKER}`,
  ];
  const messages = [
    ...lines.map((line, index) => ({ role: "tool", toolCallId: `log-${index}`, content: line })),
    { role: "tool", toolCallId: "log-inline", content: inline },
    ...incomplete.map((text, index) => ({ role: "tool", toolCallId: `bad-${index}`, content: text })),
    {
      role: "assistant",
      id: "m-log",
      toolCallId: "call-log",
      tool_calls: incomplete.map((text, index) => ({
        id: `fn-${index}`,
        type: "function",
        function: { name: "check_config", arguments: text },
      })),
    },
  ];
  const hooked = bothHooks(messages);
  for (const [hook, scrubbed] of Object.entries(hooked)) {
    const serial = JSON.stringify(scrubbed);
    JSON.parse(serial);
    assert.equal(serial.includes("[redacted]"), true, hook);
    for (const secret of ["hunter2", "abc12345", MARKER]) assert.equal(serial.includes(secret), false, `${hook} ${secret}`);
    for (let index = 0; index < lines.length; index += 1) {
      assert.equal(scrubbed[index].content, lines[index], `${hook} line ${index}`);
      assert.notEqual(scrubbed[index].content, "[redacted]", `${hook} line ${index}`);
      assert.equal(scrubbed[index].role, "tool", hook);
      assert.equal(scrubbed[index].toolCallId, `log-${index}`, hook);
    }
    assert.equal(scrubbed[lines.length].content, "[INFO] password=[redacted] on orders", hook);
    assert.notEqual(scrubbed[lines.length].content, "[redacted]", hook);
    for (let index = 0; index < incomplete.length; index += 1) {
      assert.equal(scrubbed[lines.length + 1 + index].content, "[redacted]", `${hook} incomplete ${index}`);
      assert.equal(scrubbed.at(-1).tool_calls[index].function.arguments, "[redacted]", `${hook} arguments ${index}`);
      assert.equal(scrubbed.at(-1).tool_calls[index].id, `fn-${index}`, hook);
    }
    assert.equal(scrubbed.at(-1).role, "assistant", hook);
    assert.equal(scrubbed.at(-1).id, "m-log", hook);
    assert.equal(scrubbed.at(-1).toolCallId, "call-log", hook);
  }
});

test("concatenated credential keys are redacted in both hooks and benign names stay", () => {
  const secrets = {
    privatekey: "pk-secret",
    accesskey: "ak-secret",
    secretkey: "sk-secret",
    SECRETKEY: "SK-SECRET",
    passwordvalue: "pv-secret",
  };
  const benign = {
    tokens: "not-a-secret",
    tokenExpiry: "tomorrow",
    secretName: "visible-name",
    maxTokens: "8192",
  };
  const fields = { ...secrets, ...benign };
  const message = {
    role: "assistant",
    id: "m-keys",
    toolCallId: "call-keys",
    toolCall: { id: "call-keys", name: "check_config", arguments: { ...fields } },
    tool_calls: [{
      id: "call-keys",
      type: "function",
      function: { name: "check_config", arguments: JSON.stringify(fields) },
    }],
    content: [{ type: "tool_use", id: "tu-keys", name: "check_config", input: { ...fields } }],
  };
  const toolResult = { role: "tool", toolCallId: "call-keys", content: JSON.stringify(fields) };
  const hooked = bothHooks([message, toolResult]);
  for (const [hook, scrubbed] of Object.entries(hooked)) {
    const serial = JSON.stringify(scrubbed);
    JSON.parse(serial);
    for (const secret of Object.values(secrets)) assert.equal(serial.includes(secret), false, `${hook} ${secret}`);
    const projected = scrubbed[0];
    const parsedArgs = JSON.parse(projected.tool_calls[0].function.arguments);
    const parsedResult = JSON.parse(scrubbed[1].content);
    for (const key of Object.keys(secrets)) {
      assert.equal(projected.toolCall.arguments[key], "[redacted]", `${hook} toolCall ${key}`);
      assert.equal(projected.content[0].input[key], "[redacted]", `${hook} tool_use ${key}`);
      assert.equal(parsedArgs[key], "[redacted]", `${hook} function.arguments ${key}`);
      assert.equal(parsedResult[key], "[redacted]", `${hook} tool output ${key}`);
    }
    for (const [key, value] of Object.entries(benign)) {
      assert.equal(projected.toolCall.arguments[key], value, `${hook} toolCall ${key}`);
      assert.equal(projected.content[0].input[key], value, `${hook} tool_use ${key}`);
      assert.equal(parsedArgs[key], value, `${hook} function.arguments ${key}`);
      assert.equal(parsedResult[key], value, `${hook} tool output ${key}`);
    }
    assert.equal(projected.role, "assistant", hook);
    assert.equal(projected.id, "m-keys", hook);
    assert.equal(projected.toolCallId, "call-keys", hook);
    assert.equal(projected.toolCall.id, "call-keys", hook);
    assert.equal(projected.toolCall.name, "check_config", hook);
    assert.equal(projected.tool_calls[0].id, "call-keys", hook);
    assert.equal(projected.content[0].id, "tu-keys", hook);
    assert.equal(scrubbed[1].role, "tool", hook);
    assert.equal(scrubbed[1].toolCallId, "call-keys", hook);
  }
});

test("truncated tool outputs that start with null or a number are withheld in both hooks", () => {
  const fragments = [
    JSON.stringify([null, { dbPassword: 'example"suffix' }]).slice(0, -3),
    JSON.stringify([null, { accessToken: 'example"suffix' }]).slice(0, -3),
    JSON.stringify([null, { clientSecretValue: 'example"suffix' }]).slice(0, -3),
    JSON.stringify([1, { dbPassword: 'example"suffix' }]).slice(0, -3),
    JSON.stringify([true, { dbPassword: 'example"suffix' }]).slice(0, -3),
    JSON.stringify(["row", { dbPassword: 'example"suffix' }]).slice(0, -3),
    JSON.stringify([{ note: "x" }, { dbPassword: 'example"suffix' }]).slice(0, -3),
    JSON.stringify([[], { dbPassword: 'example"suffix' }]).slice(0, -3),
  ];
  const messages = fragments.map((text, index) => ({ role: "tool", toolCallId: `trunc-${index}`, content: text }));
  const hooked = bothHooks(messages);
  for (const [hook, scrubbed] of Object.entries(hooked)) {
    const serial = JSON.stringify(scrubbed);
    JSON.parse(serial);
    assert.equal(serial.includes("suffix"), false, hook);
    assert.equal(serial.includes("example"), false, hook);
    for (let index = 0; index < fragments.length; index += 1) {
      assert.equal(scrubbed[index].content, "[redacted]", `${hook} ${index}`);
      assert.notEqual(scrubbed[index].content.includes("suffix"), true, `${hook} ${index}`);
      assert.equal(scrubbed[index].role, "tool", hook);
      assert.equal(scrubbed[index].toolCallId, `trunc-${index}`, hook);
    }
  }
});

test("closed bracket logs pass through both hooks and closed secret JSON is withheld", () => {
  const lines = [
    "[2026-12-23 10:00:01,123] INFO [Broker id=1] Started [Controller]",
    "[2026-12-23 10:00:01,123] INFO Loaded partition [orders,0]",
    "[INFO] done [ok]",
    "{{ .Values.x }}",
  ];
  const secrets = [
    '{"password":"hunter2"} extra]',
    '[null,{"password":"hunter2" extra}]',
  ];
  const messages = [
    ...lines.map((line, index) => ({ role: "tool", toolCallId: `closed-${index}`, content: line })),
    ...secrets.map((text, index) => ({ role: "tool", toolCallId: `closed-secret-${index}`, content: text })),
  ];
  const hooked = bothHooks(messages);
  for (const [hook, scrubbed] of Object.entries(hooked)) {
    const serial = JSON.stringify(scrubbed);
    JSON.parse(serial);
    assert.equal(serial.includes("hunter2"), false, hook);
    for (let index = 0; index < lines.length; index += 1) {
      assert.equal(scrubbed[index].content, lines[index], `${hook} line ${index}`);
      assert.notEqual(scrubbed[index].content, "[redacted]", `${hook} line ${index}`);
      assert.equal(scrubbed[index].role, "tool", hook);
      assert.equal(scrubbed[index].toolCallId, `closed-${index}`, hook);
    }
    for (let index = 0; index < secrets.length; index += 1) {
      assert.equal(scrubbed[lines.length + index].content, "[redacted]", `${hook} secret ${index}`);
      assert.equal(scrubbed[lines.length + index].role, "tool", hook);
      assert.equal(scrubbed[lines.length + index].toolCallId, `closed-secret-${index}`, hook);
    }
  }
});
