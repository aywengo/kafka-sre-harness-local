import assert from "node:assert/strict";
import test from "node:test";
import writeGate from "../.pi/extensions/write-gate.js";
import { previewOf } from "../src/chat-intake.mjs";
import { SCRUB_DEPTH_CAP, checkedSnapshot, payloadStillSecret, scrubProjection, scrubStructured, scrubText } from "../src/scrub.mjs";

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

test("lowercase prefixed concatenated secret keys are redacted while benign names stay intact", () => {
  const secrets = {
    mysecretkey: "SYNTHETIC_TEST_PLACEHOLDER_1",
    dbpassword: "SYNTHETIC_TEST_PLACEHOLDER_2",
    clientsecret: "SYNTHETIC_TEST_PLACEHOLDER_3",
    apppassword: "SYNTHETIC_TEST_PLACEHOLDER_4",
    rootpasswd: "SYNTHETIC_TEST_PLACEHOLDER_5",
    keypassphrase: "SYNTHETIC_TEST_PLACEHOLDER_6",
    authtoken: "SYNTHETIC_TEST_PLACEHOLDER_7",
    mysecretvalue: "SYNTHETIC_TEST_PLACEHOLDER_8",
    tlsprivatekey: "SYNTHETIC_TEST_PLACEHOLDER_9",
    clientapikey: "SYNTHETIC_TEST_PLACEHOLDER_10",
    sessioncookie: "SYNTHETIC_TEST_PLACEHOLDER_11",
    MYSECRETKEY: "SYNTHETIC_TEST_PLACEHOLDER_12",
    DBPASSWORD: "SYNTHETIC_TEST_PLACEHOLDER_13",
    CLIENTSECRET: "SYNTHETIC_TEST_PLACEHOLDER_14",
  };
  const benign = {
    tokens: "benign-tokens-count",
    maxtokens: "8192",
    maxTokens: "8192",
    secretName: "visible-secret-name",
    secretname: "visible-secret-name-lower",
    tokenExpiry: "2026-12-31",
    tokenexpiry: "2026-12-31",
    tokenizer: "cl100k",
    publicKey: "visible-public-key",
    publickey: "visible-public-key-lower",
    keystore: "/var/run/kafka/keystore.p12",
    passwordless: "false",
    passport: "visible-passport",
  };
  const fields = { ...secrets, ...benign };
  const message = {
    role: "assistant",
    id: "m-concat",
    toolCallId: "call-concat",
    toolCall: { id: "call-concat", name: "check_config", arguments: { ...fields } },
    tool_calls: [{
      id: "call-concat",
      type: "function",
      function: { name: "check_config", arguments: JSON.stringify(fields) },
    }],
    content: [{ type: "tool_use", id: "tu-concat", name: "check_config", input: { ...fields } }],
  };
  const toolResult = { role: "tool", toolCallId: "call-concat", content: JSON.stringify(fields) };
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
  }
  for (const [key, secret] of Object.entries(secrets)) {
    if (key === "sessioncookie") continue;
    const line = scrubText(`${key}=${secret} pod=demo-0`);
    assert.equal(line.includes(secret), false, `scrubText ${key}`);
    assert.equal(scrubText(line), line, `idempotent ${key}`);
    assert.equal(line.includes("pod=demo-0"), true, `tail kept ${key}`);
  }
});

test("additional sensitive field names are redacted in structured payloads and free text", () => {
  const secrets = {
    jwt: "SYNTHETIC_TEST_PLACEHOLDER_21",
    authJwt: "SYNTHETIC_TEST_PLACEHOLDER_22",
    authjwt: "SYNTHETIC_TEST_PLACEHOLDER_23",
    signingKey: "SYNTHETIC_TEST_PLACEHOLDER_24",
    signing_key: "SYNTHETIC_TEST_PLACEHOLDER_25",
    jwtsigningkey: "SYNTHETIC_TEST_PLACEHOLDER_26",
    encryptionKey: "SYNTHETIC_TEST_PLACEHOLDER_27",
    encryption_key: "SYNTHETIC_TEST_PLACEHOLDER_28",
    dataencryptionkey: "SYNTHETIC_TEST_PLACEHOLDER_29",
    connectionString: "SYNTHETIC_TEST_PLACEHOLDER_30",
    connection_string: "SYNTHETIC_TEST_PLACEHOLDER_31",
    dbconnectionstring: "SYNTHETIC_TEST_PLACEHOLDER_32",
    "sasl.jaas.config": "SYNTHETIC_TEST_PLACEHOLDER_33",
    "producer.sasl.jaas.config": "SYNTHETIC_TEST_PLACEHOLDER_34",
    saslJaasConfig: "SYNTHETIC_TEST_PLACEHOLDER_35",
    sasljaasconfig: "SYNTHETIC_TEST_PLACEHOLDER_36",
  };
  const benign = {
    signingAlgorithm: "RS256",
    encryptionAlgorithm: "AES-256-GCM",
    connectionTimeout: "5000",
    maxConnections: "32",
    "sasl.mechanism": "SCRAM-SHA-512",
    signingKeyName: "signing-key-ref",
    encryptionKeyName: "enc-key-ref",
    connectionStringName: "conn-ref",
  };
  const fields = { ...secrets, ...benign };
  const hooked = bothHooks([
    { role: "assistant", id: "m-extra", toolCallId: "call-extra", toolCall: { id: "call-extra", name: "check_config", arguments: { ...fields } } },
    { role: "tool", toolCallId: "call-extra", content: JSON.stringify(fields) },
  ]);
  for (const [hook, scrubbed] of Object.entries(hooked)) {
    const serial = JSON.stringify(scrubbed);
    JSON.parse(serial);
    for (const secret of Object.values(secrets)) assert.equal(serial.includes(secret), false, `${hook} ${secret}`);
    const parsed = JSON.parse(scrubbed[1].content);
    for (const key of Object.keys(secrets)) {
      assert.equal(scrubbed[0].toolCall.arguments[key], "[redacted]", `${hook} args ${key}`);
      assert.equal(parsed[key], "[redacted]", `${hook} output ${key}`);
    }
    for (const [key, value] of Object.entries(benign)) {
      assert.equal(scrubbed[0].toolCall.arguments[key], value, `${hook} args ${key}`);
      assert.equal(parsed[key], value, `${hook} output ${key}`);
    }
  }
  for (const [key, secret] of Object.entries(secrets)) {
    for (const sample of [`${key}=${secret} pod=demo-0`, `${key}: "${secret}" pod=demo-0`]) {
      const out = scrubText(sample);
      assert.equal(out.includes(secret), false, sample);
      assert.equal(out.includes("[redacted]"), true, sample);
      assert.equal(out.includes("pod=demo-0"), true, sample);
      assert.equal(scrubText(out), out, sample);
    }
  }
});

test("name/value JSON redacts authorization with optional key or value suffix in scrubText and both hooks", () => {
  const cases = [
    ["authorizationValue", "SYNTHETIC_TEST_PLACEHOLDER_AUTH_1"],
    ["AUTHORIZATION_KEY", "SYNTHETIC_TEST_PLACEHOLDER_AUTH_2"],
    ["authorization_value", "SYNTHETIC_TEST_PLACEHOLDER_AUTH_3"],
    ["authorizationKey", "SYNTHETIC_TEST_PLACEHOLDER_AUTH_4"],
    ["authorization-key", "SYNTHETIC_TEST_PLACEHOLDER_AUTH_5"],
    ["proxy_authorization_value", "SYNTHETIC_TEST_PLACEHOLDER_AUTH_6"],
    ["proxyAuthorizationValue", "SYNTHETIC_TEST_PLACEHOLDER_AUTH_7"],
    ["PROXY_AUTHORIZATION_KEY", "SYNTHETIC_TEST_PLACEHOLDER_AUTH_8"],
  ];
  const messages = [];
  for (const [index, [name, secret]] of cases.entries()) {
    const forward = `{"name":"${name}","value":"${secret}"}`;
    const reversed = `{"value":"${secret}","name":"${name}"}`;
    const doubleForward = JSON.stringify(forward);
    const doubleReversed = JSON.stringify(reversed);
    for (const raw of [forward, reversed, doubleForward, doubleReversed]) {
      const out = scrubText(raw);
      assert.equal(out.includes(secret), false, `${name} in ${raw}`);
      assert.equal(out.includes("[redacted]"), true, `${name} in ${raw}`);
      assert.equal(scrubText(out), out, `idempotent ${name}`);
    }
    messages.push(
      { role: "tool", toolCallId: `auth-fwd-${index}`, content: forward },
      { role: "tool", toolCallId: `auth-rev-${index}`, content: reversed },
      { role: "tool", toolCallId: `auth-dfwd-${index}`, content: doubleForward },
      { role: "tool", toolCallId: `auth-drev-${index}`, content: doubleReversed },
      { role: "tool", toolCallId: `auth-obj-${index}`, content: { value: secret, name } },
    );
  }
  const benignPair = '{"name":"secretName","value":"visible-ca"}';
  messages.push({ role: "tool", toolCallId: "auth-benign", content: benignPair });
  const hooked = bothHooks(messages);
  for (const [hook, scrubbed] of Object.entries(hooked)) {
    const serial = JSON.stringify(scrubbed);
    JSON.parse(serial);
    for (const [name, secret] of cases) {
      assert.equal(serial.includes(secret), false, `${hook} leaked ${name}`);
    }
    assert.equal(JSON.parse(scrubbed[0].content).value, "[redacted]", `${hook} forward`);
    assert.equal(JSON.parse(scrubbed[1].content).value, "[redacted]", `${hook} reversed`);
    assert.equal(JSON.parse(JSON.parse(scrubbed[2].content)).value, "[redacted]", `${hook} double forward`);
    assert.equal(JSON.parse(JSON.parse(scrubbed[3].content)).value, "[redacted]", `${hook} double reversed`);
    assert.equal(scrubbed[4].content.value, "[redacted]", `${hook} structured object`);
    assert.equal(JSON.parse(scrubbed.at(-1).content).value, "visible-ca", `${hook} benign name/value kept`);
  }
});

test("case-insensitive Name/Key/Value pairs are redacted in both hooks and timestamp-prefixed diagnostics stay intact", () => {
  const pairCases = [
    ["Name", "Value", "authorizationValue", "SYNTHETIC_TEST_PLACEHOLDER_CI_1"],
    ["Name", "Value", "AUTHORIZATION_KEY", "SYNTHETIC_TEST_PLACEHOLDER_CI_2"],
    ["NAME", "VALUE", "authorizationValue", "SYNTHETIC_TEST_PLACEHOLDER_CI_3"],
    ["Key", "Value", "authorizationValue", "SYNTHETIC_TEST_PLACEHOLDER_CI_4"],
    ["KEY", "VALUE", "AUTHORIZATION_KEY", "SYNTHETIC_TEST_PLACEHOLDER_CI_5"],
  ];
  const pairMessages = [];
  for (const [index, [labelKey, valueKey, label, secret]] of pairCases.entries()) {
    const forward = JSON.stringify({ [labelKey]: label, [valueKey]: secret });
    const reversed = JSON.stringify({ [valueKey]: secret, [labelKey]: label });
    const doubleForward = JSON.stringify(forward);
    const doubleReversed = JSON.stringify(reversed);
    for (const raw of [forward, reversed, doubleForward, doubleReversed]) {
      const out = scrubText(raw);
      assert.equal(out.includes(secret), false, `scrubText ${labelKey}/${valueKey} ${label}`);
      assert.equal(scrubText(out), out, `idempotent ${labelKey}/${valueKey} ${label}`);
    }
    pairMessages.push(
      { role: "tool", toolCallId: `ci-fwd-${index}`, content: forward },
      { role: "tool", toolCallId: `ci-rev-${index}`, content: reversed },
      { role: "tool", toolCallId: `ci-dfwd-${index}`, content: doubleForward },
      { role: "tool", toolCallId: `ci-drev-${index}`, content: doubleReversed },
      { role: "tool", toolCallId: `ci-obj-${index}`, content: { [valueKey]: secret, [labelKey]: label } },
    );
  }
  const benignLabelOnly = '{"Name":"dbpassword","status":"missing"}';
  const benignPair = '{"Name":"secretName","Value":"visible-ca"}';
  const benignTimestampLog = '[2026-12-01 10:00:00] INFO {"name":"dbpassword","status":"missing"}';
  const benignTimestampUpper = '[2026-12-01 10:00:00] INFO {"Name":"dbpassword","status":"missing"}';
  const timestampSensitivePair = '[2026-12-01 10:00:00] INFO {"Name":"authorizationValue","Value":"SYNTHETIC_TEST_PLACEHOLDER_TS_1"}';
  const timestampTruncObj = '[2026-12-01 10:00:00] INFO {"dbpassword":"SYNTHETIC_TEST_PLACEHOLDER_TS_2';
  const timestampTruncArray = `[2026-12-01 10:00:00] INFO ${JSON.stringify([null, { info: JSON.stringify({ sessioncookie: "SYNTHETIC_TEST_PLACEHOLDER_TS_3" }) }]).slice(0, -5)}`;
  const timestampCompleteArray = `[2026-12-01 10:00:00] INFO ${JSON.stringify([null, { Name: "authorizationValue", Value: "SYNTHETIC_TEST_PLACEHOLDER_TS_4" }])}`;

  const messages = [
    ...pairMessages,
    { role: "tool", toolCallId: "ci-benign-label", content: benignLabelOnly },
    { role: "tool", toolCallId: "ci-benign-pair", content: benignPair },
    { role: "tool", toolCallId: "ts-benign-log", content: benignTimestampLog },
    { role: "tool", toolCallId: "ts-benign-upper", content: benignTimestampUpper },
    { role: "tool", toolCallId: "ts-sens-pair", content: timestampSensitivePair },
    { role: "tool", toolCallId: "ts-trunc-obj", content: timestampTruncObj },
    { role: "tool", toolCallId: "ts-trunc-arr", content: timestampTruncArray },
    { role: "tool", toolCallId: "ts-complete-arr", content: timestampCompleteArray },
  ];
  const hooked = bothHooks(messages);
  for (const [hook, scrubbed] of Object.entries(hooked)) {
    const serial = JSON.stringify(scrubbed);
    JSON.parse(serial);
    for (const [, , label, secret] of pairCases) {
      assert.equal(serial.includes(secret), false, `${hook} leaked ${label}`);
    }
    for (const secret of [
      "SYNTHETIC_TEST_PLACEHOLDER_TS_1",
      "SYNTHETIC_TEST_PLACEHOLDER_TS_2",
      "SYNTHETIC_TEST_PLACEHOLDER_TS_3",
      "SYNTHETIC_TEST_PLACEHOLDER_TS_4",
    ]) {
      assert.equal(serial.includes(secret), false, `${hook} leaked ${secret}`);
    }
    assert.equal(JSON.parse(scrubbed[0].content).Value, "[redacted]", `${hook} Name/Value forward`);
    assert.equal(JSON.parse(scrubbed[1].content).Value, "[redacted]", `${hook} Name/Value reversed`);
    assert.equal(JSON.parse(JSON.parse(scrubbed[2].content)).Value, "[redacted]", `${hook} double Name/Value forward`);
    assert.equal(JSON.parse(JSON.parse(scrubbed[3].content)).Value, "[redacted]", `${hook} double Name/Value reversed`);
    assert.equal(scrubbed[4].content.Value, "[redacted]", `${hook} structured Name/Value`);
    const base = pairMessages.length;
    assert.equal(scrubbed[base].content, benignLabelOnly, `${hook} label-only kept`);
    assert.equal(scrubbed[base + 1].content, benignPair, `${hook} benign Name/Value kept`);
    assert.equal(scrubbed[base + 2].content, benignTimestampLog, `${hook} timestamp diagnostic preserved`);
    assert.equal(scrubbed[base + 3].content, benignTimestampUpper, `${hook} timestamp upper diagnostic preserved`);
    assert.equal(scrubbed[base + 4].content, '[2026-12-01 10:00:00] INFO {"Name":"authorizationValue","Value":"[redacted]"}', `${hook} timestamp pair redacted`);
    assert.equal(scrubbed[base + 5].content, "[2026-12-01 10:00:00] INFO [redacted]", `${hook} timestamp truncated obj withheld`);
    assert.equal(scrubbed[base + 6].content, "[2026-12-01 10:00:00] INFO [redacted]", `${hook} timestamp truncated array withheld`);
    assert.equal(scrubbed[base + 7].content, '[2026-12-01 10:00:00] INFO [null,{"Name":"authorizationValue","Value":"[redacted]"}]', `${hook} timestamp complete array redacted`);
  }
});

test("multi-segment embedded JSON scanner redacts after numeric tags, assignment prefixes, and multi-encoded objects in both hooks", () => {
  const mk = (id) => `SYNTHETIC_TEST_PLACEHOLDER_SEG_${id}`;
  const ts = "[2026-12-01 10:00:00]";
  const benignDiagnostic = `${ts} INFO {"name":"dbpassword","status":"missing"}`;
  const benignTagAssign = `${ts} INFO [0] payload={"name":"dbpassword","status":"missing"}`;

  const secrets = [];
  const nextSecret = (tag) => {
    const val = mk(tag);
    secrets.push(val);
    return val;
  };

  const cases = [
    // 1. Complete and truncated JSON object & null-first array after INFO [0]
    ["tag0-obj-complete", `${ts} INFO [0] ${JSON.stringify({ sessioncookie: nextSecret("1") })}`],
    ["tag0-obj-trunc", `${ts} INFO [0] ${JSON.stringify({ sessioncookie: nextSecret("2") }).slice(0, -3)}`],
    ["tag0-pair-complete", `${ts} INFO [0] ${JSON.stringify({ Name: "authorizationValue", Value: nextSecret("3") })}`],
    ["tag0-pair-trunc", `${ts} INFO [0] ${JSON.stringify({ Name: "authorizationValue", Value: nextSecret("4") }).slice(0, -3)}`],
    ["tag0-arr-complete", `${ts} INFO [0] ${JSON.stringify([null, { sessioncookie: nextSecret("5") }])}`],
    ["tag0-arr-trunc", `${ts} INFO [0] ${JSON.stringify([null, { info: JSON.stringify({ sessioncookie: nextSecret("6") }) }]).slice(0, -5)}`],
    // 2. Complete and truncated object, null-first array, double-, and triple-encoded after INFO payload= and INFO [0] payload=
    ["assign-obj-complete", `${ts} INFO payload=${JSON.stringify({ sessioncookie: nextSecret("7") })}`],
    ["assign-obj-trunc", `${ts} INFO payload=${JSON.stringify({ sessioncookie: nextSecret("8") }).slice(0, -3)}`],
    ["assign-arr-complete", `${ts} INFO payload=${JSON.stringify([null, { sessioncookie: nextSecret("9") }])}`],
    ["assign-arr-trunc", `${ts} INFO payload=${JSON.stringify([null, { info: JSON.stringify({ sessioncookie: nextSecret("10") }) }]).slice(0, -5)}`],
    ["assign-dbl-obj-complete", `${ts} INFO payload=${JSON.stringify(JSON.stringify({ sessioncookie: nextSecret("11") }))}`],
    ["assign-dbl-obj-trunc", `${ts} INFO payload=${JSON.stringify(JSON.stringify({ sessioncookie: nextSecret("12") })).slice(0, -6)}`],
    ["assign-dbl-arr-complete", `${ts} INFO payload=${JSON.stringify(JSON.stringify([null, { sessioncookie: nextSecret("13") }]))}`],
    ["assign-dbl-arr-trunc", `${ts} INFO payload=${JSON.stringify(JSON.stringify([null, { sessioncookie: nextSecret("14") }])).slice(0, -6)}`],
    ["assign-tri-obj-complete", `${ts} INFO payload=${JSON.stringify(JSON.stringify(JSON.stringify({ sessioncookie: nextSecret("15") })))}`],
    ["assign-tri-obj-trunc", `${ts} INFO payload=${JSON.stringify(JSON.stringify(JSON.stringify({ sessioncookie: nextSecret("16") }))).slice(0, -10)}`],
    ["assign-tri-arr-complete", `${ts} INFO payload=${JSON.stringify(JSON.stringify(JSON.stringify([null, { sessioncookie: nextSecret("17") }])))}`],
    ["assign-tri-arr-trunc", `${ts} INFO payload=${JSON.stringify(JSON.stringify(JSON.stringify([null, { sessioncookie: nextSecret("18") }]))).slice(0, -10)}`],
    ["tag0-assign-obj-complete", `${ts} INFO [0] payload=${JSON.stringify({ sessioncookie: nextSecret("19") })}`],
    ["tag0-assign-tri-obj-complete", `${ts} INFO [0] payload=${JSON.stringify(JSON.stringify(JSON.stringify({ sessioncookie: nextSecret("20") })))}`],
    ["tag0-assign-tri-obj-trunc", `${ts} INFO [0] payload=${JSON.stringify(JSON.stringify(JSON.stringify({ sessioncookie: nextSecret("21") }))).slice(0, -10)}`],
    // 3. Single-, double-, and triple-encoded objects after INFO and INFO [0]
    ["info-dbl-obj-complete", `${ts} INFO ${JSON.stringify(JSON.stringify({ sessioncookie: nextSecret("22") }))}`],
    ["info-dbl-obj-trunc", `${ts} INFO ${JSON.stringify(JSON.stringify({ sessioncookie: nextSecret("23") })).slice(0, -6)}`],
    ["info-tri-obj-complete", `${ts} INFO ${JSON.stringify(JSON.stringify(JSON.stringify({ sessioncookie: nextSecret("24") })))}`],
    ["info-tri-obj-trunc", `${ts} INFO ${JSON.stringify(JSON.stringify(JSON.stringify({ sessioncookie: nextSecret("25") }))).slice(0, -10)}`],
    ["tag0-tri-obj-complete", `${ts} INFO [0] ${JSON.stringify(JSON.stringify(JSON.stringify({ Name: "AUTHORIZATION_KEY", Value: nextSecret("26") })))}`],
    ["tag0-tri-obj-trunc", `${ts} INFO [0] ${JSON.stringify(JSON.stringify(JSON.stringify({ sessioncookie: nextSecret("27") }))).slice(0, -10)}`],
    // 4. Multi-segment log line: benign diagnostic followed by sensitive payload= on the same line
    ["multi-seg-line", `${ts} INFO [0] check={"name":"dbpassword","status":"missing"} payload=${JSON.stringify({ sessioncookie: nextSecret("28") })}`],
  ];

  const messages = [
    ...cases.map(([id, content]) => ({ role: "tool", toolCallId: id, content })),
    { role: "tool", toolCallId: "benign-missing-field", content: benignDiagnostic },
    { role: "tool", toolCallId: "benign-tag-assign", content: benignTagAssign },
  ];

  const hooked = bothHooks(messages);
  for (const [hook, scrubbed] of Object.entries(hooked)) {
    const serial = JSON.stringify(scrubbed);
    JSON.parse(serial);
    for (const secret of secrets) {
      assert.equal(serial.includes(secret), false, `${hook} leaked ${secret}`);
    }
    assert.equal(
      scrubbed[cases.length - 1].content,
      `${ts} INFO [0] check={"name":"dbpassword","status":"missing"} payload={"sessioncookie":"[redacted]"}`,
      `${hook} multi-segment line keeps benign check and redacts payload`,
    );
    assert.equal(scrubbed[cases.length].content, benignDiagnostic, `${hook} benign missing-field log preserved verbatim`);
    assert.equal(scrubbed[cases.length + 1].content, benignTagAssign, `${hook} benign tag+assign diagnostic preserved verbatim`);
  }
});

test("credential labels and CLI flags followed by JSON-like values are redacted across segment boundaries and checkedSnapshot rejects raw / accepts scrubbed", () => {
  const cases = [
    ["quoted-bracket-password", 'password="[SYNTHETIC_FIXTURE_1]"', "SYNTHETIC_FIXTURE_1"],
    ["quoted-bracket-dbpassword", 'dbpassword="[SYNTHETIC_FIXTURE_1B]"', "SYNTHETIC_FIXTURE_1B"],
    ["quoted-json-password", 'password="{\\"plain\\":\\"SYNTHETIC_FIXTURE_2\\"}"', "SYNTHETIC_FIXTURE_2"],
    ["quoted-json-log-prefix", '[2026-12-01 10:00:00] INFO [0] password="{\\"plain\\":\\"SYNTHETIC_FIXTURE_2B\\"}"', "SYNTHETIC_FIXTURE_2B"],
    ["double-encoded-password", `password=${JSON.stringify(JSON.stringify({ plain: "SYNTHETIC_FIXTURE_2C" }))}`, "SYNTHETIC_FIXTURE_2C"],
    ["cli-flag-object", '--password {"plain":"SYNTHETIC_FIXTURE_3"}', "SYNTHETIC_FIXTURE_3"],
    ["cli-flag-object-spaces", '--password {"a": "SYNTHETIC_FIXTURE_3A", "b": "SYNTHETIC_FIXTURE_3B"}', "SYNTHETIC_FIXTURE_3A"],
    ["cli-flag-object-spaces-second", '--password {"a": "SYNTHETIC_FIXTURE_3A", "b": "SYNTHETIC_FIXTURE_3B"}', "SYNTHETIC_FIXTURE_3B"],
    ["assign-object-spaces", 'password={"plain": "SYNTHETIC_FIXTURE_3C"}', "SYNTHETIC_FIXTURE_3C"],
    ["assign-sessioncookie-object", 'sessioncookie={"plain": "SYNTHETIC_FIXTURE_4"}', "SYNTHETIC_FIXTURE_4"],
  ];

  const benignLogs = [
    '[2026-12-01 10:00:00] INFO {"name":"dbpassword","status":"missing"}',
    '[2026-12-01 10:00:00] INFO [0] payload={"name":"dbpassword","status":"missing"}',
    '{"Name":"secretName","Value":"visible-ca"}',
  ];

  for (const [label, raw, marker] of cases) {
    const rawMsg = { role: "tool", toolCallId: label, content: raw };
    assert.equal(checkedSnapshot(rawMsg).ok, false, `checkedSnapshot must reject raw ${label}`);

    const hooked = bothHooks([rawMsg]);
    for (const [hook, scrubbed] of Object.entries(hooked)) {
      const serial = JSON.stringify(scrubbed);
      JSON.parse(serial);
      assert.equal(serial.includes(marker), false, `${hook} leaked ${label}`);
      assert.equal(serial.includes("[redacted]"), true, `${hook} redacted ${label}`);
      assert.equal(checkedSnapshot(scrubbed).ok, true, `checkedSnapshot must accept scrubbed ${hook} ${label}`);
    }
  }

  for (const benign of benignLogs) {
    const msg = { role: "tool", toolCallId: "benign-snap", content: benign };
    assert.equal(checkedSnapshot(msg).ok, true, `checkedSnapshot must accept benign ${benign}`);
    const hooked = bothHooks([msg]);
    for (const [hook, scrubbed] of Object.entries(hooked)) {
      assert.equal(scrubbed[0].content, benign, `${hook} preserves benign ${benign}`);
      assert.equal(checkedSnapshot(scrubbed).ok, true, `checkedSnapshot accepts scrubbed benign ${hook}`);
    }
  }
});

test("double-JSON-stringified truncated arrays are withheld and valid double-encoded arrays stay structured", () => {
  const truncatedDouble = [
    JSON.stringify(JSON.stringify([null, { dbpassword: 'SYNTHETIC_TEST_PLACEHOLDER_41"tail' }])).slice(0, -5),
    JSON.stringify(JSON.stringify([null, { mysecretkey: 'SYNTHETIC_TEST_PLACEHOLDER_42"tail' }])).slice(0, -4),
    JSON.stringify(JSON.stringify([1, { clientsecret: 'SYNTHETIC_TEST_PLACEHOLDER_43"tail' }])).slice(0, -6),
    JSON.stringify(JSON.stringify([true, { signingKey: 'SYNTHETIC_TEST_PLACEHOLDER_44"tail' }])).slice(0, -5),
    JSON.stringify(JSON.stringify(["row", { connectionString: 'SYNTHETIC_TEST_PLACEHOLDER_45"tail' }])).slice(0, -5),
    JSON.stringify(JSON.stringify([{ note: "x" }, { "sasl.jaas.config": 'SYNTHETIC_TEST_PLACEHOLDER_46"tail' }])).slice(0, -5),
    JSON.stringify(JSON.stringify([null, { jwt: "SYNTHETIC_TEST_PLACEHOLDER_47" }]).slice(0, -3)),
    '"[null,{\\"encryptionKey\\":\\"SYNTHETIC_TEST_PLACEHOLDER_48\\',
    JSON.stringify(JSON.stringify(JSON.stringify([null, { saslJaasConfig: 'SYNTHETIC_TEST_PLACEHOLDER_49"tail' }]))).slice(0, -8),
    // Truncated array starting with null holding nested sessioncookie JSON inside an info string (single and double stringified)
    JSON.stringify([null, { info: JSON.stringify({ sessioncookie: "SYNTHETIC_TEST_PLACEHOLDER_51" }) }]).slice(0, -5),
    JSON.stringify([null, { info: JSON.stringify({ sessioncookie: "SYNTHETIC_TEST_PLACEHOLDER_52" }), extra: "tail" }]).slice(0, -5),
    JSON.stringify(JSON.stringify([null, { info: JSON.stringify({ sessioncookie: "SYNTHETIC_TEST_PLACEHOLDER_53" }) }])).slice(0, -8),
    JSON.stringify([null, { info: JSON.stringify({ padding: "x".repeat(250), sessioncookie: "SYNTHETIC_TEST_PLACEHOLDER_54" }) }]).slice(0, -5),
    // Budget exhaustion (>= 4096 and 8192 padding) and \uXXXX-escaped keys inside truncated null-first arrays
    JSON.stringify([null, { info: JSON.stringify({ padding: "x".repeat(4096), sessioncookie: "SYNTHETIC_TEST_PLACEHOLDER_55" }) }]).slice(0, -5),
    JSON.stringify([null, { info: JSON.stringify({ padding: "x".repeat(8192), sessioncookie: "SYNTHETIC_TEST_PLACEHOLDER_56" }) }]).slice(0, -5),
    JSON.stringify(JSON.stringify([null, { info: JSON.stringify({ padding: "x".repeat(4096), sessioncookie: "SYNTHETIC_TEST_PLACEHOLDER_57" }) }])).slice(0, -8),
    JSON.stringify([null, { info: '{"session\\u0063ookie":"SYNTHETIC_TEST_PLACEHOLDER_58"' }]).slice(0, -3),
    JSON.stringify([null, { info: `{"padding":"${"x".repeat(4096)}","session\\u0063ookie":"SYNTHETIC_TEST_PLACEHOLDER_59"` }]).slice(0, -3),
    `[null,{"session\\u0063ookie":"SYNTHETIC_TEST_PLACEHOLDER_60`,
  ];
  // Also verify scrubText directly withholds truncated null-first arrays at >= 4096 padding and escaped keys.
  for (const sample of truncatedDouble.slice(-6)) {
    const textOut = scrubText(sample);
    assert.equal(textOut, "[redacted]", sample.slice(0, 80));
    assert.equal(textOut.includes("SYNTHETIC_TEST_PLACEHOLDER_"), false);
    assert.equal(scrubText(textOut), textOut);
    assert.equal(scrubStructured(sample), "[redacted]");
    assert.equal(scrubProjection(sample), "[redacted]");
  }
  const completeDouble = JSON.stringify(JSON.stringify([null, { dbpassword: "SYNTHETIC_TEST_PLACEHOLDER_50", keep: "visible-value" }]));
  const benignQuotedLog = '"[2026-12-23 10:00:01] INFO broker started';

  const messages = [
    ...truncatedDouble.map((text, index) => ({ role: "tool", toolCallId: `dbl-${index}`, content: text })),
    { role: "tool", toolCallId: "dbl-complete", content: completeDouble },
    { role: "tool", toolCallId: "dbl-benign", content: benignQuotedLog },
  ];
  const hooked = bothHooks(messages);
  for (const [hook, scrubbed] of Object.entries(hooked)) {
    const serial = JSON.stringify(scrubbed);
    JSON.parse(serial);
    assert.equal(serial.includes("SYNTHETIC_TEST_PLACEHOLDER_"), false, hook);
    assert.equal(serial.includes("tail"), false, hook);
    for (let index = 0; index < truncatedDouble.length; index += 1) {
      assert.equal(scrubbed[index].content, "[redacted]", `${hook} truncated double ${index}`);
      assert.equal(scrubbed[index].toolCallId, `dbl-${index}`, hook);
    }
    const completeOut = scrubbed[truncatedDouble.length].content;
    const innerParsed = JSON.parse(JSON.parse(completeOut));
    assert.equal(innerParsed[1].dbpassword, "[redacted]", hook);
    assert.equal(innerParsed[1].keep, "visible-value", hook);
    assert.equal(scrubbed[truncatedDouble.length + 1].content, benignQuotedLog, hook);
  }
});

test("scrubbing handles 4,000-deep cyclic object and array graphs without stack overflow", () => {
  // 4,000-deep cyclic object graph
  const objRoot = { role: "assistant", id: "m-deep-cycle", mysecretkey: "SYNTHETIC_TEST_PLACEHOLDER_60" };
  let cur = objRoot;
  for (let i = 0; i < 4000; i += 1) {
    const next = { level: i, dbpassword: `SYNTHETIC_TEST_PLACEHOLDER_OBJ_${i}` };
    cur.child = next;
    cur = next;
  }
  cur.back = objRoot;

  // 4,000-deep cyclic array graph
  const arrRoot = ["SYNTHETIC-SECRET-MARKER-arr-top"];
  let arrCur = arrRoot;
  for (let i = 0; i < 4000; i += 1) {
    const next = [{ jwt: `SYNTHETIC_TEST_PLACEHOLDER_ARR_${i}` }];
    arrCur.push(next);
    arrCur = next;
  }
  arrCur.push(arrRoot);

  // Mutual cycle and shared non-cyclic sibling
  const shared = { clientsecret: "SYNTHETIC_TEST_PLACEHOLDER_SHARED", keep: "ok" };
  const mutualA = { name: "a", left: shared, right: shared };
  const mutualB = { name: "b", peer: mutualA };
  mutualA.peer = mutualB;

  // Exponential diamond DAG at depth 32
  let dag = { signingKey: "SYNTHETIC_TEST_PLACEHOLDER_DAG" };
  for (let i = 0; i < SCRUB_DEPTH_CAP; i += 1) dag = { left: dag, right: dag };

  assert.equal(payloadStillSecret(objRoot), true);
  assert.equal(payloadStillSecret(arrRoot), true);

  for (const fn of [scrubStructured, scrubProjection]) {
    let scrubbedObj;
    let scrubbedArr;
    let scrubbedMutual;
    let scrubbedDag;
    let scrubbedNegDepth;
    assert.doesNotThrow(() => { scrubbedObj = fn(objRoot); });
    assert.doesNotThrow(() => { scrubbedArr = fn(arrRoot); });
    assert.doesNotThrow(() => { scrubbedMutual = fn(mutualA); });
    assert.doesNotThrow(() => { scrubbedDag = fn(dag); });
    assert.doesNotThrow(() => { scrubbedNegDepth = fn(objRoot, -5000); });

    for (const out of [scrubbedObj, scrubbedArr, scrubbedMutual, scrubbedDag, scrubbedNegDepth]) {
      const serial = JSON.stringify(out);
      assert.equal(serial.includes("SYNTHETIC_TEST_PLACEHOLDER_"), false);
      assert.equal(serial.includes("SYNTHETIC-SECRET-MARKER-"), false);
      assert.equal(payloadStillSecret(out), false);
    }
    assert.equal(scrubbedObj.mysecretkey, "[redacted]");
    assert.equal(scrubbedMutual.left.keep, "ok");
    assert.equal(scrubbedMutual.right.keep, "ok");
    assert.equal(scrubbedMutual.left.clientsecret, "[redacted]");
    assert.equal(scrubbedMutual.right.clientsecret, "[redacted]");
    assert.equal(scrubbedMutual.peer.peer, "[redacted]");
  }

  const hooked = bothHooks([objRoot, { role: "tool", toolCallId: "arr-1", content: arrRoot }]);
  for (const [hook, scrubbed] of Object.entries(hooked)) {
    const serial = JSON.stringify(scrubbed);
    JSON.parse(serial);
    assert.equal(serial.includes("SYNTHETIC_TEST_PLACEHOLDER_"), false, hook);
    assert.equal(serial.includes("SYNTHETIC-SECRET-MARKER-"), false, hook);
    assert.equal(scrubbed[0].id, "m-deep-cycle", hook);
  }
});

test("long ASCII words stay linear in scrubText and previewOf even with assignment and JSON delimiters present", () => {
  const plain = `${"a".repeat(19_999)} ${"b".repeat(100)}`;
  const mixed = `{"ok":1}\nfoo=bar ${"a".repeat(19_999)} ${"b".repeat(100)}`;

  assert.equal(scrubText(plain), plain);
  assert.equal(scrubText(mixed), mixed);

  const fastest = (fn, value) => Math.min(...Array.from({ length: 10 }, () => {
    const start = performance.now();
    fn(value);
    return performance.now() - start;
  }));

  // Warmup once, then verify fastest-of-10 stays well under a generous CI-safe ceiling.
  scrubText(plain);
  scrubText(mixed);
  previewOf(plain);
  previewOf(mixed);

  assert.equal(fastest(scrubText, plain) < 50, true, "scrubText(plain) should stay fast");
  assert.equal(fastest(scrubText, mixed) < 50, true, "scrubText(mixed) should stay fast");
  assert.equal(fastest(previewOf, plain) < 50, true, "previewOf(plain) should stay fast");
  assert.equal(fastest(previewOf, mixed) < 50, true, "previewOf(mixed) should stay fast");
});

test("32-char and 40-char prefixed secret keys redact identically across free text, single-line JSON, and multiline JSON while keeping benign keys", () => {
  const p32 = "a".repeat(32);
  const p40 = "a".repeat(40);
  const secrets = [];
  const nextSecret = (tag) => {
    const val = `SYNTHETIC_TEST_PLACEHOLDER_PREFIX_${tag}`;
    secrets.push(val);
    return val;
  };

  const cases = [
    ["p32-assign-eq", `${p32}password=${nextSecret("1")}`],
    ["p40-assign-eq", `${p40}password=${nextSecret("2")}`],
    ["p32-assign-colon", `${p32}secretkey:${nextSecret("3")}`],
    ["p40-assign-colon", `${p40}secretkey:${nextSecret("4")}`],
    ["p32-json-single", JSON.stringify({ [`${p32}password`]: nextSecret("5"), keep: "visible-32" })],
    ["p40-json-single", JSON.stringify({ [`${p40}password`]: nextSecret("6"), keep: "visible-40" })],
    ["p32-json-secretkey", JSON.stringify({ [`${p32}secretkey`]: nextSecret("7"), keep: "visible-sk32" })],
    ["p40-json-secretkey", JSON.stringify({ [`${p40}secretkey`]: nextSecret("8"), keep: "visible-sk40" })],
    ["p32-json-multiline-val-nextline", `{\n  "${p32}password":\n    "${nextSecret("9")}"\n}`],
    ["p40-json-multiline-val-nextline", `{\n  "${p40}password":\n    "${nextSecret("10")}"\n}`],
    ["p32-json-multiline-embedded-nl", `{\n  "${p32}password":\n    "${nextSecret("11A")}\n${nextSecret("11B")}"\n}`],
    ["p40-json-multiline-embedded-nl", `{\n  "${p40}password":\n    "${nextSecret("12A")}\n${nextSecret("12B")}"\n}`],
    [
      "repeated-keys-one-line",
      `${p32}password=${nextSecret("13")} ${p40}secretkey:${nextSecret("14")} password=${nextSecret("15")} token=${nextSecret("16")}`,
    ],
  ];

  const benignText = `${p32}secretName=visible-ca ${p40}secretName=visible-ca-40 passwordless=true maxTokens=100 tokenExpiry=3600 publicKey=visible-pub`;
  const benignJson = JSON.stringify({
    [`${p32}secretName`]: "visible-ca",
    [`${p40}secretName`]: "visible-ca-40",
    passwordless: true,
    maxTokens: 100,
    tokenExpiry: 3600,
  });

  for (const [label, raw] of cases) {
    const out = scrubText(raw);
    assert.equal(out.includes("SYNTHETIC_TEST_PLACEHOLDER_PREFIX_"), false, `scrubText leaked ${label}`);
    assert.equal(out.includes("[redacted]"), true, `scrubText redacted ${label}`);
    assert.equal(scrubText(out), out, `scrubText idempotent ${label}`);
  }
  assert.equal(scrubText(benignText), benignText);
  assert.equal(scrubText(benignJson), benignJson);

  const messages = [
    ...cases.map(([id, content]) => ({ role: "tool", toolCallId: id, content })),
    { role: "tool", toolCallId: "benign-prefix-text", content: benignText },
    { role: "tool", toolCallId: "benign-prefix-json", content: benignJson },
  ];
  const hooked = bothHooks(messages);
  for (const [hook, scrubbed] of Object.entries(hooked)) {
    const serial = JSON.stringify(scrubbed);
    JSON.parse(serial);
    for (const secret of secrets) {
      assert.equal(serial.includes(secret), false, `${hook} leaked ${secret}`);
    }
    assert.equal(JSON.parse(scrubbed[4].content).keep, "visible-32", `${hook} kept p32 benign field`);
    assert.equal(JSON.parse(scrubbed[5].content).keep, "visible-40", `${hook} kept p40 benign field`);
    assert.equal(scrubbed[cases.length].content, benignText, `${hook} preserved benign text`);
    assert.equal(scrubbed[cases.length + 1].content, benignJson, `${hook} preserved benign JSON`);
    assert.equal(checkedSnapshot(scrubbed).ok, true, `${hook} checkedSnapshot ok`);
  }
});

test("single-pass embedded JSON placeholder restoration is lossless for dollar replacements and literal tag prefixes across many segments", () => {
  const ts = "[2026-12-01 10:00:00]";
  const segments = [];
  const expectedSegments = [];
  const secrets = [];

  for (let i = 0; i < 40; i += 1) {
    if (i % 5 === 0) {
      const secret = `SYNTHETIC_TEST_PLACEHOLDER_RESTORE_${i}`;
      secrets.push(secret);
      segments.push(`s${i}=${JSON.stringify({ keep: `ok-${i}`, dbpassword: secret })}`);
      expectedSegments.push(`s${i}=${JSON.stringify({ keep: `ok-${i}`, dbpassword: "[redacted]" })}`);
    } else if (i === 1) {
      const special = JSON.stringify({ pattern: "$& $$ $' $1", marker: "KSREJSONSEG0Z KSREJSONSEG1Z" });
      segments.push(`s${i}=${special}`);
      expectedSegments.push(`s${i}=${special}`);
    } else if (i === 2) {
      const encoded = JSON.stringify(JSON.stringify({ literal: "$& $$ $' $1", tag: "KSREJSONSEG" }));
      segments.push(`s${i}=${encoded}`);
      expectedSegments.push(`s${i}=${encoded}`);
    } else {
      const benign = JSON.stringify({ idx: i, status: "ok" });
      segments.push(`s${i}=${benign}`);
      expectedSegments.push(`s${i}=${benign}`);
    }
  }

  const line = `${ts} INFO KSREJSONSEG0Z ${segments.join(" ")} KSREJSONSEG99Z`;
  const expected = `${ts} INFO KSREJSONSEG0Z ${expectedSegments.join(" ")} KSREJSONSEG99Z`;

  assert.equal(checkedSnapshot({ content: line }).ok, false);
  assert.equal(scrubStructured(line), expected);
  assert.equal(scrubProjection(line), expected);

  const hooked = bothHooks([{ role: "tool", toolCallId: "multi-restore", content: line }]);
  for (const [hook, scrubbed] of Object.entries(hooked)) {
    const serial = JSON.stringify(scrubbed);
    JSON.parse(serial);
    for (const secret of secrets) {
      assert.equal(serial.includes(secret), false, `${hook} leaked ${secret}`);
    }
    assert.equal(scrubbed[0].content, expected, `${hook} lossless restoration with $ and KSREJSONSEG`);
    assert.equal(checkedSnapshot(scrubbed).ok, true, `${hook} checkedSnapshot accepts restored output`);
  }
});

test("4,000-deep acyclic and cyclic graphs (including toJSON returns) fail closed in checkedSnapshot, payloadStillSecret, and both hooks without stack overflow", () => {
  // 4,000-deep acyclic object with synthetic marker at depth 4,000
  let acyclicObjSecret = { password: "SYNTHETIC_TEST_PLACEHOLDER_ACYCLIC_OBJ_4000" };
  for (let i = 0; i < 4000; i += 1) acyclicObjSecret = { child: acyclicObjSecret };

  // 4,000-deep acyclic object with NO secret (still exceeds SCRUB_DEPTH_CAP)
  let acyclicObjBenign = { keep: "visible" };
  for (let i = 0; i < 4000; i += 1) acyclicObjBenign = { child: acyclicObjBenign };

  // 4,000-deep acyclic array with synthetic marker at depth 4,000
  let acyclicArrSecret = ["SYNTHETIC-SECRET-MARKER-acyclic-arr-4000"];
  for (let i = 0; i < 4000; i += 1) acyclicArrSecret = [acyclicArrSecret];

  // 4,000-deep cyclic object
  const cyclicObj = { role: "tool", id: "cyc-4000" };
  let curObj = cyclicObj;
  for (let i = 0; i < 4000; i += 1) {
    const next = { password: `SYNTHETIC_TEST_PLACEHOLDER_CYC_${i}` };
    curObj.child = next;
    curObj = next;
  }
  curObj.back = cyclicObj;

  // 4,000-deep cyclic array
  const cyclicArr = ["SYNTHETIC-SECRET-MARKER-cyc-arr-0"];
  let curArr = cyclicArr;
  for (let i = 0; i < 4000; i += 1) {
    const next = [{ token: `SYNTHETIC_TEST_PLACEHOLDER_CARR_${i}` }];
    curArr.push(next);
    curArr = next;
  }
  curArr.push(cyclicArr);

  // 100-deep object returned by toJSON() (exceeds SCRUB_DEPTH_CAP = 32, small enough that JSON.stringify succeeds)
  let deep100Benign = { keep: "ok" };
  for (let i = 0; i < 100; i += 1) deep100Benign = { child: deep100Benign };
  let deep100Secret = { password: "SYNTHETIC_TEST_PLACEHOLDER_TOJSON_100" };
  for (let i = 0; i < 100; i += 1) deep100Secret = { child: deep100Secret };

  // Exponential diamond DAG at SCRUB_DEPTH_CAP
  let diamondDag = { keep: "ok" };
  for (let i = 0; i < SCRUB_DEPTH_CAP; i += 1) diamondDag = { left: diamondDag, right: diamondDag };

  const toJsonCases = [
    ["toJSON 100-deep benign", { toJSON() { return deep100Benign; } }],
    ["toJSON 100-deep secret", { toJSON() { return deep100Secret; } }],
    ["toJSON 4000-deep acyclic secret", { toJSON() { return acyclicObjSecret; } }],
    ["toJSON 4000-deep acyclic benign", { toJSON() { return acyclicObjBenign; } }],
    ["toJSON 4000-deep acyclic array secret", { toJSON() { return acyclicArrSecret; } }],
    ["toJSON 4000-deep cyclic object", { toJSON() { return cyclicObj; } }],
    ["toJSON 4000-deep cyclic array", { toJSON() { return cyclicArr; } }],
  ];

  // Direct checkedSnapshot & payloadStillSecret without prior scrub must fail closed quickly with zero stack overflow.
  const startDirect = performance.now();
  for (const [label, raw] of [
    ["raw 4000-deep acyclic obj secret", acyclicObjSecret],
    ["raw 4000-deep acyclic obj benign", acyclicObjBenign],
    ["raw 4000-deep acyclic arr secret", acyclicArrSecret],
    ["raw 4000-deep cyclic obj", cyclicObj],
    ["raw 4000-deep cyclic arr", cyclicArr],
    ["raw 32-deep diamond DAG", diamondDag],
    ...toJsonCases,
  ]) {
    let snap;
    let still;
    assert.doesNotThrow(() => { snap = checkedSnapshot(raw); }, label);
    assert.doesNotThrow(() => { still = payloadStillSecret(raw); }, label);
    assert.equal(snap.ok, false, `${label}: checkedSnapshot must fail closed`);
    assert.equal(snap.value, null, `${label}: checkedSnapshot value must be null`);
    assert.equal(still, true, `${label}: payloadStillSecret must be true`);
  }
  assert.equal(performance.now() - startDirect < 2000, true, "deep/cyclic direct checks should stay bounded and fast");

  // Scrubbing deep graphs caps at SCRUB_DEPTH_CAP so scrubbed output passes checkedSnapshot and leaks zero markers.
  for (const raw of [acyclicObjSecret, acyclicObjBenign, acyclicArrSecret, cyclicObj, cyclicArr]) {
    for (const fn of [scrubStructured, scrubProjection]) {
      const scrubbed = fn(raw);
      const snap = checkedSnapshot(scrubbed);
      assert.equal(snap.ok, true);
      const serial = JSON.stringify(snap.value);
      assert.equal(serial.includes("SYNTHETIC_TEST_PLACEHOLDER_"), false);
      assert.equal(serial.includes("SYNTHETIC-SECRET-MARKER-"), false);
      assert.equal(payloadStillSecret(scrubbed), false);
    }
  }

  // Both Pi hooks handle raw 4,000-deep acyclic/cyclic messages and toJSON() returning deep graphs safely.
  const hookMessages = [
    { role: "tool", toolCallId: "acyc-obj", content: acyclicObjSecret },
    { role: "tool", toolCallId: "acyc-arr", content: acyclicArrSecret },
    { role: "tool", toolCallId: "cyc-obj", content: cyclicObj },
    { role: "tool", toolCallId: "cyc-arr", content: cyclicArr },
    { role: "tool", toolCallId: "tojson-4000-secret", content: { toJSON() { return acyclicObjSecret; } } },
    { role: "tool", toolCallId: "tojson-4000-benign", content: { toJSON() { return acyclicObjBenign; } } },
    { role: "tool", toolCallId: "tojson-100-benign", content: { toJSON() { return deep100Benign; } } },
    { role: "tool", toolCallId: "tojson-cyc", content: { toJSON() { return cyclicObj; } } },
  ];
  const hooked = bothHooks(hookMessages);
  for (const [hook, result] of Object.entries(hooked)) {
    const serial = JSON.stringify(result);
    JSON.parse(serial);
    assert.equal(serial.includes("SYNTHETIC_TEST_PLACEHOLDER_"), false, hook);
    assert.equal(serial.includes("SYNTHETIC-SECRET-MARKER-"), false, hook);
  }
  assert.deepEqual(hooked.before_provider_request, []);
  assert.deepEqual(hooked.context[4], { role: "tool", content: "[redacted]" });
  assert.deepEqual(hooked.context[5], { role: "tool", content: "[redacted]" });
  assert.deepEqual(hooked.context[6], { role: "tool", content: "[redacted]" });
  assert.deepEqual(hooked.context[7], { role: "tool", content: "[redacted]" });
});

test(">= 65-char prefixed secret keys redact across structured, JSON, multiline, truncated, and embedded surfaces while preserving benign keys and sub-ms 20 KB latency", () => {
  const p65 = "a".repeat(65);
  const p100 = "b".repeat(100);
  const p256 = "c".repeat(256);

  const secretFields = {
    [`${p65}password`]: "SYNTHETIC_TEST_PLACEHOLDER_LONG_1",
    [`${p65}_secret_key`]: "SYNTHETIC_TEST_PLACEHOLDER_LONG_2",
    [`${p65}secretkey`]: "SYNTHETIC_TEST_PLACEHOLDER_LONG_3",
    [`${p65}clientsecret`]: "SYNTHETIC_TEST_PLACEHOLDER_LONG_4",
    [`${p65}saslJaasConfig`]: "SYNTHETIC_TEST_PLACEHOLDER_LONG_5",
    [`${p100}password`]: "SYNTHETIC_TEST_PLACEHOLDER_LONG_6",
    [`${p100}_secret_key`]: "SYNTHETIC_TEST_PLACEHOLDER_LONG_7",
    [`${p100}clientsecret`]: "SYNTHETIC_TEST_PLACEHOLDER_LONG_8",
    [`${p256}password`]: "SYNTHETIC_TEST_PLACEHOLDER_LONG_9",
    [`${p256}secretkey`]: "SYNTHETIC_TEST_PLACEHOLDER_LONG_10",
    [`${p256}.sasl.jaas.config`]: "SYNTHETIC_TEST_PLACEHOLDER_LONG_11",
    [`${p256}saslJaasConfig`]: "SYNTHETIC_TEST_PLACEHOLDER_LONG_12",
  };
  const benignFields = {
    [`${p65}secretName`]: "visible-secret-name-65",
    [`${p65}maxTokens`]: "8192",
    [`${p65}tokenExpiry`]: "2026-12-31",
    [`${p100}passwordless`]: "false",
    [`${p100}tokenizer`]: "cl100k",
    [`${p256}publicKey`]: "visible-pub-256",
    [`${p256}keystore`]: "/var/run/kafka/keystore.p12",
    [`${p256}passport`]: "visible-passport-256",
    [`${p256}secretName`]: "visible-secret-name-256",
    [`${p256}maxTokens`]: "4096",
  };
  const combined = { ...secretFields, ...benignFields };

  // Direct checkedSnapshot must reject every raw >= 65-char secret key and accept benign ones.
  for (const [key, val] of Object.entries(secretFields)) {
    assert.equal(checkedSnapshot({ [key]: val }).ok, false, `checkedSnapshot must reject raw ${key.slice(-20)}`);
    assert.equal(payloadStillSecret({ [key]: val }), true, `payloadStillSecret must flag raw ${key.slice(-20)}`);
  }
  assert.equal(checkedSnapshot(benignFields).ok, true, "checkedSnapshot must accept >= 65-char benign keys");
  assert.equal(payloadStillSecret(benignFields), false, "payloadStillSecret must allow >= 65-char benign keys");

  // Multiline JSON, truncated JSON fragments, and embedded JSON preceded by >= 65-char sensitive assignment.
  const multiline65 = `{\n  "${p65}password":\n    "SYNTHETIC_TEST_PLACEHOLDER_ML_1\nSYNTHETIC_TEST_PLACEHOLDER_ML_2"\n}`;
  const multiline256 = `{\n  "${p256}secretkey": "SYNTHETIC_TEST_PLACEHOLDER_ML_3\nSYNTHETIC_TEST_PLACEHOLDER_ML_4"\n}`;
  const trunc65 = `{"${p65}password":"SYNTHETIC_TEST_PLACEHOLDER_TR_1`;
  const trunc100 = `[null,{"${p100}secretkey":"SYNTHETIC_TEST_PLACEHOLDER_TR_2`;
  const trunc256 = `{"${p256}clientsecret":"SYNTHETIC_TEST_PLACEHOLDER_TR_3`;
  const embedded65 = `[2026-12-01 10:00:00] INFO ${p65}password={"plain":"SYNTHETIC_TEST_PLACEHOLDER_EMB_1"}`;
  const embedded256 = `[2026-12-01 10:00:00] INFO ${p256}secretkey={"plain":"SYNTHETIC_TEST_PLACEHOLDER_EMB_2"}`;

  for (const [label, sample] of [
    ["multiline65", multiline65],
    ["multiline256", multiline256],
    ["trunc65", trunc65],
    ["trunc100", trunc100],
    ["trunc256", trunc256],
    ["assign65", `${p65}password=SYNTHETIC_TEST_PLACEHOLDER_EQ_1 pod=demo-0`],
    ["assign256", `${p256}secretkey:"SYNTHETIC_TEST_PLACEHOLDER_EQ_2" pod=demo-0`],
  ]) {
    assert.equal(checkedSnapshot({ content: sample }).ok, false, `checkedSnapshot raw ${label}`);
    const out = scrubText(sample);
    assert.equal(out.includes("SYNTHETIC_TEST_PLACEHOLDER_"), false, `scrubText leaked ${label}`);
    assert.equal(scrubText(out), out, `scrubText idempotent ${label}`);
  }
  for (const [label, sample] of [
    ["embedded65", embedded65],
    ["embedded256", embedded256],
  ]) {
    assert.equal(checkedSnapshot({ content: sample }).ok, false, `checkedSnapshot raw ${label}`);
    const structuredOut = scrubStructured(sample);
    assert.equal(structuredOut.includes("SYNTHETIC_TEST_PLACEHOLDER_"), false, `scrubStructured leaked ${label}`);
    assert.equal(checkedSnapshot({ content: structuredOut }).ok, true, `checkedSnapshot scrubbed ${label}`);
  }

  // Both hooks on structured object, JSON string, multiline JSON, truncated JSON, and embedded assignment.
  const messages = [
    { role: "assistant", id: "m-long", toolCallId: "call-long", toolCall: { id: "call-long", name: "check_config", arguments: { ...combined } } },
    { role: "tool", toolCallId: "json-long", content: JSON.stringify(combined) },
    { role: "tool", toolCallId: "ml-65", content: multiline65 },
    { role: "tool", toolCallId: "ml-256", content: multiline256 },
    { role: "tool", toolCallId: "tr-65", content: trunc65 },
    { role: "tool", toolCallId: "tr-100", content: trunc100 },
    { role: "tool", toolCallId: "tr-256", content: trunc256 },
    { role: "tool", toolCallId: "emb-65", content: embedded65 },
    { role: "tool", toolCallId: "emb-256", content: embedded256 },
  ];
  const hooked = bothHooks(messages);
  for (const [hook, scrubbed] of Object.entries(hooked)) {
    const serial = JSON.stringify(scrubbed);
    JSON.parse(serial);
    assert.equal(serial.includes("SYNTHETIC_TEST_PLACEHOLDER_"), false, `${hook} leaked >= 65-char secret`);
    const parsedJson = JSON.parse(scrubbed[1].content);
    for (const key of Object.keys(secretFields)) {
      assert.equal(scrubbed[0].toolCall.arguments[key], "[redacted]", `${hook} obj ${key.slice(-20)}`);
      assert.equal(parsedJson[key], "[redacted]", `${hook} json ${key.slice(-20)}`);
    }
    for (const [key, value] of Object.entries(benignFields)) {
      assert.equal(scrubbed[0].toolCall.arguments[key], value, `${hook} benign obj ${key.slice(-20)}`);
      assert.equal(parsedJson[key], value, `${hook} benign json ${key.slice(-20)}`);
    }
    assert.equal(checkedSnapshot(scrubbed).ok, true, `${hook} checkedSnapshot accepts scrubbed`);
  }

  // 20 KB plain and mixed (: = " \n) long-word latency must remain linear and fast (no backtracking).
  const longPlain = `${"a".repeat(20_000)} ${"b".repeat(100)}`;
  const longMixed = `{"ok":1}\nfoo=bar:"baz"\n${"a".repeat(20_000)}:"${"b".repeat(100)}"\n`;
  scrubText(longPlain);
  scrubText(longMixed);
  previewOf(longPlain);
  previewOf(longMixed);
  const fastest = (fn, input) => Math.min(...Array.from({ length: 10 }, () => {
    const from = performance.now();
    fn(input);
    return performance.now() - from;
  }));
  assert.equal(fastest(scrubText, longPlain) < 50, true, "scrubText 20 KB plain");
  assert.equal(fastest(scrubText, longMixed) < 50, true, "scrubText 20 KB mixed");
  assert.equal(fastest(previewOf, longPlain) < 50, true, "previewOf 20 KB plain");
  assert.equal(fastest(previewOf, longMixed) < 50, true, "previewOf 20 KB mixed");
});
