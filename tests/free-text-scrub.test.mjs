import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { loadJson } from "../src/clusters.mjs";
import { addAgentNote, appendAction, outboundNoteText, redactSecrets } from "../src/memory.mjs";
import { collectCluster, rootCauseOf, summarizeEvents, summarizeKafka, summarizeKafkaConnect, summarizeKafkaConnector } from "../src/k8s.mjs";
import { holdsClearCredential, holdsCredentialFlag, scrubText } from "../src/scrub.mjs";
import { triage } from "../src/triage.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const MARK = "SYNTHETIC-SECRET-MARKER";
const COND = `${MARK}-cond01`;
const EVENT_BEARER = `${MARK}-event01abc`;
const EVENT_KEY = `${MARK}-event02`;
const TEXT_PASSWORD = `${MARK}-text01`;
const TEXT_TOKEN = `${MARK}-text02`;
const ALL = [COND, EVENT_BEARER, EVENT_KEY, TEXT_PASSWORD, TEXT_TOKEN];

function incidentFile() {
  return {
    cluster: "demo",
    text: `Brokers are down. password=${TEXT_PASSWORD} and I ran kubectl --token ${TEXT_TOKEN} get pods`,
    observed: {
      kafka: {
        items: [{
          metadata: { name: "demo" },
          status: {
            kafkaVersion: "4.0.0",
            conditions: [{ type: "Ready", status: "False", reason: "NotReady", message: `Login failed for sasl.jaas.config password=${COND} on listener` }],
          },
        }],
      },
      pods: { items: [] },
      events: {
        items: [{
          type: "Warning",
          reason: "Unhealthy",
          involvedObject: { name: "demo-kafka-0" },
          message: `Readiness probe failed: Authorization: Bearer ${EVENT_BEARER} and api_key=${EVENT_KEY}`,
        }],
      },
    },
  };
}

test("scrubText catches the credential shapes and keeps ordinary text", () => {
  assert.equal(scrubText(`password=${COND}`), "password=[redacted]");
  assert.equal(scrubText(`Authorization: Bearer ${EVENT_BEARER}`), "Authorization: [redacted]");
  assert.equal(scrubText(`curl -H "Bearer ${EVENT_BEARER}" x`).includes(EVENT_BEARER), false);
  assert.equal(scrubText(`kubectl --token ${TEXT_TOKEN} get pods`), "kubectl --token [redacted] get pods");
  assert.equal(scrubText(`client_secret: ${COND}`), "client_secret: [redacted]");
  const harmless = [
    "Under-replicated partitions",
    "Readiness probe failed",
    "token bucket exhausted",
    "Secret demo-cluster-ca-cert was not found",
    "Back-off restarting failed container kafka in pod demo-kafka-0",
    "Liveness probe failed: HTTP probe failed with statuscode: 500",
    "",
  ];
  for (const line of harmless) assert.equal(scrubText(line), line);
  assert.equal(scrubText(undefined), "");
  assert.equal(scrubText(null), "");
});

test("scrubText catches names that hold a credential word and values in quotes", () => {
  assert.equal(scrubText("KAFKA_PASSWORD=hunter2"), "KAFKA_PASSWORD=[redacted]");
  assert.equal(scrubText("AWS_SECRET_ACCESS_KEY=abc"), "AWS_SECRET_ACCESS_KEY=[redacted]");
  assert.equal(scrubText("secretKey=abc"), "secretKey=[redacted]");
  assert.equal(scrubText("clientSecretValue: abc"), "clientSecretValue: [redacted]");
  assert.equal(scrubText('password: "hunter two"'), "password: [redacted]");
  assert.equal(scrubText("password: 'hunter two' next"), "password: [redacted] next");
  assert.equal(scrubText("kubectl --password 'hunter two' get pods"), "kubectl --password [redacted] get pods");
  assert.equal(scrubText('kubectl --token="hunter two" get pods'), "kubectl --token=[redacted] get pods");
  for (const text of ["hunter two", "two'", "two\""]) {
    assert.equal(scrubText(`password: "hunter two" --password 'hunter two'`).includes(text), false, text);
  }
  for (const control of ["retention.ms=86400000", "kubectl get pods -n kafka", "partitions: 3", "Ready=False"]) {
    assert.equal(scrubText(control), control);
  }
});

test("every flag whose name holds a credential word is redacted, with a space and with =", () => {
  for (const flag of ["--client-secret", "--sasl-password", "--api-key", "--secret", "--password-file", "-token"]) {
    assert.equal(scrubText(`kubectl get pods ${flag} ${COND} -n kafka`), `kubectl get pods ${flag} [redacted] -n kafka`, flag);
    assert.equal(scrubText(`kubectl get pods ${flag}=${COND} -n kafka`), `kubectl get pods ${flag}=[redacted] -n kafka`, flag);
    assert.equal(scrubText(`kubectl get pods ${flag} 'a b' -n kafka`), `kubectl get pods ${flag} [redacted] -n kafka`, flag);
  }
  assert.equal(scrubText("kubectl --kubeconfig /tmp/k get pods"), "kubectl --kubeconfig [redacted] get pods");
  assert.equal(scrubText("kubectl get pods --tail 5"), "kubectl get pods --tail 5");
});

test("a name that ends in a credential word is redacted, and one that only starts with it is left alone", () => {
  for (const name of ["KAFKA_PASSWORD", "secretKey", "AWS_SECRET_ACCESS_KEY", "ssl.keystore.password", "clientSecretValue", "ssl.key.passphrase"]) {
    assert.equal(scrubText(`${name}=${COND} next`), `${name}=[redacted] next`, name);
  }
  // A credential word at the end of a name with a colon after it is redacted, even in ordinary text.
  assert.equal(scrubText("Secret: reads are denied"), "Secret: [redacted] are denied");
  for (const text of [
    "token-expiry: 3 findings",
    "Topic my-tokens-topic: partitions=12",
    "tokens: 5",
    "max_tokens: 400",
    "secretName: demo-clients-ca-cert",
    "tokenTtl: 3600",
    "sasl.oauthbearer.token.endpoint.url=https://idp.example.com/token",
    "secret-read: refused by gate",
  ]) {
    assert.equal(scrubText(text), text);
  }
});

test("a BEGIN line with no END keeps the text around it", () => {
  const sentence = "unable to load: expected '-----BEGIN CERTIFICATE-----' but got garbage. demo-broker-0 CrashLoopBackOff, restarts: 12";
  const out = scrubText(sentence);
  assert.equal(out.includes("BEGIN"), false);
  assert.ok(out.includes("demo-broker-0 CrashLoopBackOff, restarts: 12"), out);
  const truncated = scrubText("-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA\nabcdEFGH+/==\nZm9vYmFy\nWarning Unhealthy on demo-broker-0");
  for (const gone of ["BEGIN", "MIIEowIBAAKCAQEA", "abcdEFGH", "Zm9vYmFy"]) assert.equal(truncated.includes(gone), false, gone);
  assert.ok(truncated.includes("Warning Unhealthy on demo-broker-0"), truncated);
  assert.equal(scrubText("a\n-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----\nb"), "a\n[redacted]\nb");
});

test("user information in a URL is redacted", () => {
  assert.equal(scrubText(`pull https://user:${COND}@registry.example.com/path failed`), "pull https://[redacted]@registry.example.com/path failed");
  assert.equal(scrubText("https://registry.example.com:8080/path"), "https://registry.example.com:8080/path");
});

test("the scrub and the flag check stay fast on hostile text of 100,000 characters", () => {
  const n = 100000;
  const inputs = {
    "--token and spaces": "--token" + " ".repeat(n),
    "--token repeated": " --" + "token".repeat(n / 5),
    "password and spaces": "password" + " ".repeat(n),
    "authorization and spaces": "authorization" + " ".repeat(n),
    "PEM with no END": "-----BEGIN A-----" + "x".repeat(n),
    "https and a run": "https://" + "a".repeat(n),
    "many BEGIN lines": "-----BEGIN A-----".repeat(n / 17),
    "many BEGIN lines and text": "-----BEGIN A-----\nabc\n".repeat(n / 22),
    "many userinfo starts": "://a:".repeat(n / 5),
    "a long flag name": "--" + "a-token".repeat(n / 7),
    "many flags": "--token ".repeat(n / 8),
    "many sk- starts": `${"sk"}-`.repeat(n / 3),
    "many sk-ant- starts": `${"sk"}-${"ant"}-`.repeat(n / 7),
    "sk- and a run that ends in _": `${"sk"}-${"a".repeat(n)}_`,
    "sk-ant- and a run of dashes": `${"sk"}-${"ant"}-${"-".repeat(n)}`,
    "many AKIA starts": `${"AK"}${"IA"}`.repeat(n / 4),
    "many gh starts": `${"gh"}${"p"}_`.repeat(n / 4),
    "gh and a run that ends in _": `${"gh"}${"p"}_${"a".repeat(n)}_`,
    "github_pat_ and a run of _": `${"github"}${"_pat"}_${"_".repeat(n)}-`,
  };
  for (const [name, text] of Object.entries(inputs)) {
    for (const [fn, run] of [["scrubText", scrubText], ["holdsCredentialFlag", holdsCredentialFlag]]) {
      const started = performance.now();
      run(text);
      const ms = performance.now() - started;
      assert.ok(ms < 500, `${fn} took ${Math.round(ms)} ms on ${name}`);
    }
  }
});

test("scrubText keeps everything redactSecrets removes, so scrubBundle behaves as before", () => {
  const dirty = `a xoxb-12345-abc b -----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY----- --token=${COND}`;
  assert.equal(scrubText(dirty).includes("xoxb-12345-abc"), false);
  assert.equal(scrubText(dirty).includes(COND), false);
  assert.equal(redactSecrets("a xoxb-12345-abc b"), "a [redacted] b");
});

test("a condition message on a Kafka resource is scrubbed", () => {
  const list = { items: [{ metadata: { name: "demo" }, status: { conditions: [{ type: "Ready", status: "False", message: `Login failed password=${COND} on listener` }] } }] };
  const [line] = summarizeKafka(list);
  assert.equal(line.includes(COND), false);
  assert.match(line, /password=\[redacted\] on listener/);
});

test("a condition message on a KafkaConnect resource is scrubbed", () => {
  const list = { items: [{ metadata: { name: "demo-connect" }, status: { conditions: [{ type: "Ready", status: "False", message: `Auth failed: Authorization: Bearer ${EVENT_BEARER}` }] } }] };
  const [line] = summarizeKafkaConnect(list);
  assert.equal(line.includes(EVENT_BEARER), false);
  assert.match(line, /\[redacted\]/);
});

test("a Warning event message is scrubbed", () => {
  const list = { items: [{ type: "Warning", reason: "Unhealthy", involvedObject: { name: "demo-kafka-0" }, message: `probe failed api_key=${EVENT_KEY}` }] };
  const [line] = summarizeEvents(list);
  assert.equal(line.includes(EVENT_KEY), false);
  assert.match(line, /api_key=\[redacted\]/);
});

test("a value is scrubbed before the 240 character cut, not after", () => {
  const padding = "x".repeat(215);
  const list = { items: [{ type: "Warning", reason: "Unhealthy", involvedObject: { name: "demo-kafka-0" }, message: `${padding} password=${COND}` }] };
  const [line] = summarizeEvents(list);
  // Cut after the scrub, the value is gone whole. Cut before it, a prefix of it would be left.
  assert.equal(line.includes("SYNTHETIC"), false);
  assert.equal(line.includes("MARKER"), false);
});

test("a connector trace line is scrubbed, whether it is a cause or the first line", () => {
  const cause = rootCauseOf(`org.apache.kafka.connect.errors.ConnectException: wrapper\nCaused by: java.io.IOException: bad login password=${COND}\n\tat a.b.C(C.java:1)`);
  assert.equal(cause.includes(COND), false);
  assert.match(cause, /password=\[redacted\]/);
  const first = rootCauseOf(`Failed with token: ${TEXT_TOKEN}\n\tat a.b.C(C.java:1)`);
  assert.equal(first.includes(TEXT_TOKEN), false);
  const lines = summarizeKafkaConnector({
    items: [{
      metadata: { name: "sink" },
      status: {
        conditions: [{ type: "Ready", status: "True" }],
        connectorStatus: { connector: { state: "RUNNING" }, tasks: [{ id: 0, state: "FAILED", trace: `X: boom\nCaused by: Y: secret=${COND}` }] },
      },
    }],
  });
  assert.equal(lines[0].includes(COND), false);
});

test("a kubectl error message that echoes a credential is scrubbed", async () => {
  const result = await collectCluster(
    { name: "demo", kubeContext: "ro-ctx", namespace: "kafka" },
    async () => { throw new Error(`Unable to connect: token=${COND}`); },
  );
  assert.equal(result.errors.join("\n").includes(COND), false);
  assert.match(result.errors.join("\n"), /token=\[redacted\]/);
});

test("triage keeps all five synthetic secrets out of the report and the model packet", async () => {
  const config = await loadJson(new URL("../config/clusters.example.json", import.meta.url));
  const bodies = [];
  const report = await triage(incidentFile(), {
    config,
    llm: {
      baseUrl: "http://127.0.0.1:11434/v1",
      model: "demo-model",
      timeoutMs: 5000,
      fetchImpl: async (_url, init) => {
        bodies.push(init.body);
        return { ok: true, json: async () => ({ choices: [{ message: { content: "The brokers are not ready." } }] }) };
      },
    },
    verifierUrl: "http://127.0.0.1:1",
    verifierTimeoutMs: 500,
    execImpl: async () => { throw new Error("kubectl should not run for a fixture"); },
  });
  assert.equal(bodies.length, 1, "the model was asked once");
  const surfaces = {
    markdown: report.markdown,
    text: report.text,
    observed: JSON.stringify(report.observed),
    findings: JSON.stringify(report.findings),
    report: JSON.stringify(report),
    request: bodies.join("\n"),
  };
  for (const [where, value] of Object.entries(surfaces)) {
    for (const secret of ALL) assert.equal(value.includes(secret), false, `${secret} reached ${where}`);
    assert.equal(value.includes(MARK), false, `a marker prefix reached ${where}`);
  }
  assert.match(report.markdown, /password=\[redacted\]/);
  assert.match(report.text, /--token \[redacted\] get pods/);
  assert.match(bodies[0], /Brokers are down/);
});

async function readTree(dir) {
  const parts = [];
  for (const entry of await readdir(dir, { recursive: true, withFileTypes: true })) {
    if (entry.isFile()) parts.push(await readFile(path.join(entry.parentPath ?? entry.path, entry.name), "utf8"));
  }
  return parts.join("\n");
}

test("the CLI prints and writes none of the five synthetic secrets", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-scrub-"));
  const file = path.join(dir, "incident.json");
  await writeFile(file, JSON.stringify(incidentFile()));
  const outbox = path.join(dir, "outbox");
  const memory = path.join(dir, "memory");
  const result = await new Promise((resolve) => {
    const child = spawn(process.execPath, [
      "src/cli.mjs", "triage",
      "--file", file,
      "--config", "config/clusters.example.json",
      "--no-llm",
      "--outbox", outbox,
      "--memory", memory,
      "--lock", path.join(dir, "loop.lock"),
    ], { cwd: root, env: { ...process.env, KAFKA_SRE_AUDIT: path.join(dir, "audit") } });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("close", (code) => resolve({ code, stdout, stderr }));
  });
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /password=\[redacted\]/);
  assert.equal(result.stdout.includes(MARK), false, "stdout");
  assert.equal(result.stderr.includes(MARK), false, "stderr");
  const written = await readTree(outbox);
  assert.ok(written.length > 0, "the outbox has a file");
  assert.equal(written.includes(MARK), false, "outbox");
  const remembered = await readTree(memory);
  assert.ok(remembered.length > 0, "the memory has a log");
  assert.equal(remembered.includes(MARK), false, "memory");
});

test("an action log summary keeps no credential in a flag, a name: value pair or an Authorization header", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "ksre-action-scrub-"));
  try {
    const summary = `allow helm upgrade demo chart --set auth.password=${MARK}-x token: ${MARK}-y Authorization: Bearer ${MARK}-zzzzzzzz -n kafka`;
    await appendAction(dir, { kind: "gate", source: "cli", environment: "ro", summary }, new Date("2026-12-06T08:00:00Z"));
    const written = await readTree(dir);
    assert.ok(written.length > 0, "the action log was written");
    assert.equal(written.includes(MARK), false, "no marker is kept");
    assert.match(written, /allow helm upgrade demo chart/);
    assert.match(written, /-n kafka/);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("holdsCredentialFlag sees a credential flag with a value and leaves other flags alone", () => {
  for (const text of ["kubectl --token abc get pods", "kubectl --token=abc get pods", "kafka-topics.sh --list --password abc", "tool -api-key=abc", "tool --client-secret abc", "tool --Authorization abc"]) {
    assert.equal(holdsCredentialFlag(text), true, text);
  }
  for (const text of ["kubectl get pods --tail 5", "kubectl get pods -n kafka", "kafka-topics.sh --bootstrap-server x:9092 --list", "kubectl get secret", "kubectl --token"]) {
    assert.equal(holdsCredentialFlag(text), false, text);
  }
});

test("max-tokens and tokens are not credential flags, and camelCase token and secret flags still are", () => {
  for (const text of ["--max-tokens 800", "node src/cli.mjs memory brief --env prod --max-tokens 800", "--tokens 5"]) {
    assert.equal(scrubText(text), text, text);
    assert.equal(holdsCredentialFlag(text), false, text);
  }
  for (const text of ["--tokenFile abc", "--secretKey abc"]) {
    assert.equal(holdsCredentialFlag(text), true, text);
    assert.equal(scrubText(text), text.replace("abc", "[redacted]"), text);
  }
});

// Synthetic values in the shape of a bare credential. Each is put together at
// run time, so no file in the repository holds one whole.
const GH_FORMS = ["p", "o", "u", "s", "r"].map((kind, i) => `${"gh"}${kind}_${"ABCDE"[i].repeat(36)}`);
const GH_FINE = `${"github"}${"_pat"}_${"F".repeat(22)}_${"g".repeat(40)}`;
const AWS_LONG = `${"AK"}${"IA"}${"2".repeat(16)}`;
const AWS_SHORT = `${"AS"}${"IA"}${"7".repeat(16)}`;
const SK_ANT = `${"sk"}-${"ant"}-api03-${"h".repeat(28)}`;
const SK_PROJ = `${"sk"}-${"proj"}-${"J".repeat(28)}`;
const SK_PLAIN = `${"sk"}-${"K".repeat(24)}`;
const BARE = [...GH_FORMS, GH_FINE, AWS_LONG, AWS_SHORT, SK_ANT, SK_PROJ, SK_PLAIN];

test("a bare GitHub token, AWS access key ID or sk- API key is redacted, and the text around it is kept", () => {
  assert.equal(BARE.length, 11);
  for (const value of BARE) {
    for (const run of [redactSecrets, scrubText]) {
      assert.equal(run(value), "[redacted]", run.name);
      assert.equal(run(`pushed with ${value} to origin`), "pushed with [redacted] to origin", run.name);
      assert.equal(run(`(${value}), then demo-kafka-0.`), "([redacted]), then demo-kafka-0.", run.name);
      assert.equal(run(`first\n${value}\nlast`), "first\n[redacted]\nlast", run.name);
    }
  }
  const all = `seen: ${BARE.join(" ")} end`;
  assert.equal(redactSecrets(all), `seen: ${BARE.map(() => "[redacted]").join(" ")} end`);
  assert.equal(scrubText(all), redactSecrets(all));
});

test("a bare token in a flag, a URL, a header or a pair keeps the format those had before", () => {
  for (const value of BARE) {
    for (const run of [redactSecrets, scrubText]) {
      assert.equal(run(`kubectl --token ${value} get pods`), "kubectl --token [redacted] get pods", run.name);
      assert.equal(run(`kubectl --token=${value} get pods`), "kubectl --token=[redacted] get pods", run.name);
      assert.equal(run(`pull https://user:${value}@registry.example.com/path failed`), "pull https://[redacted]@registry.example.com/path failed", run.name);
    }
    assert.equal(scrubText(`Authorization: Bearer ${value}`), "Authorization: [redacted]");
    assert.equal(scrubText(`curl -H "Bearer ${value}" x`), 'curl -H "Bearer [redacted]" x');
    assert.equal(scrubText(`password=${value} next`), "password=[redacted] next");
    assert.equal(scrubText(`api_key=${value} next`), "api_key=[redacted] next");
    assert.equal(scrubText(`api_key: "${value}" next`), "api_key: [redacted] next");
    assert.equal(scrubText(`AWS_ACCESS_KEY_ID=${value} next`), "AWS_ACCESS_KEY_ID=[redacted] next");
  }
});

test("ordinary names, ids, digests and short strings are not taken for a bare token", () => {
  const digest = `sha256:${"0ded8a9b".repeat(8)}`;
  const harmless = [
    "demo-kafka-0",
    "strimzi-cluster-operator-v0.45.0",
    `cor_${"01J9ABCDEF"}${"1234567890"}`,
    "inc_20261212_001",
    digest,
    "task-config-rebalance",
    "sk-short",
    "AKIA123",
    "ghp_short",
    "my-cluster-kafka-bootstrap.kafka.svc:9092",
    `${"desk"}-${"b".repeat(24)}`,
    `${"task"}-${"a".repeat(24)}`,
    `${"x"}${GH_FORMS[0]}`,
    `${AWS_LONG}9`,
    `${"AK"}${"IA"}${"a".repeat(16)}`,
    `${"gh"}${"x"}_${"A".repeat(36)}`,
    `${"sk"}-${"K".repeat(19)}`,
    "Pod demo-kafka-0 in namespace kafka is CrashLoopBackOff, restarts: 12",
    "KafkaRebalance my-rebalance is ProposalReady",
  ];
  assert.equal(digest.length, 71);
  for (const text of harmless) {
    assert.equal(redactSecrets(text), text, text);
    assert.equal(scrubText(text), text, text);
    assert.equal(scrubText(`see ${text} now`), `see ${text} now`, text);
  }
});

test("an agent note that holds a bare token is refused, from addAgentNote or from memory agent --add", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "ksre-note-scrub-"));
  try {
    const memory = path.join(dir, "memory");
    await assert.rejects(
      () => addAgentNote(memory, `Direct note. The runner used ${BARE.join(" and ")} on demo-kafka-0.`, new Date("2026-12-12T08:00:00Z")),
      /not saved because it contains a credential/,
    );
    const result = await new Promise((resolve) => {
      const child = spawn(process.execPath, [
        "src/cli.mjs", "memory", "agent",
        "--add", `Command line note. The runner used ${BARE.join(", ")} on demo-kafka-1.`,
        "--memory", memory,
      ], { cwd: root, env: { ...process.env, KAFKA_SRE_AUDIT: path.join(dir, "audit") } });
      let stdout = "";
      let stderr = "";
      child.stdout.on("data", (chunk) => { stdout += chunk; });
      child.stderr.on("data", (chunk) => { stderr += chunk; });
      child.on("close", (code) => resolve({ code, stdout, stderr }));
    });
    assert.equal(result.code, 1, result.stderr);
    assert.match(result.stderr, /not saved because it contains a credential/);
    assert.equal(result.stdout.includes("agent: written"), false);
    const agent = await readFile(path.join(memory, "agent.md"), "utf8").catch(() => "");
    assert.equal(agent.includes("Direct note"), false);
    assert.equal(agent.includes("Command line"), false);
    const everything = `${agent}\n${result.stdout}\n${result.stderr}`;
    for (const value of BARE) assert.equal(everything.includes(value), false, "a bare token was kept");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("free text hides a second value, a closed JSON line, and the other forms that still showed", async () => {
  const secret = "QaForm91";
  const hidden = [
    `password=one,${secret}`,
    `password=one secret=${secret}`,
    `{"password":"a\n${secret}"}`,
    `{"password":"a\t${secret}"}`,
    `authorization ${secret}`,
    `Authorization ${secret}`,
    `redis://:9092,${secret}/x@db`,
    `{"name":"KAFKA_PASSWORD","value":"${secret}"}`,
    `{"value":"${secret}","name":"KAFKA_PASSWORD"}`,
    `{"name": "KAFKA_PASSWORD", "value": "${secret}"}`,
    `pwd=${secret}`,
    `password1=${secret}`,
    `password=[redacted],${secret}`,
    `the password is ${secret}`,
    `\u201cpassword\u201d: \u201c${secret}\u201d`,
    `["--password","${secret}"]`,
    `["--password", "${secret}"]`,
    `https://example.com/hook?sig=${secret}`,
    `OAUTHBEARER a7${secret}`,
    `sasl OAUTHBEARER "${secret}"`,
    `oauthbearer=${secret}7`,
    `OAUTHBEARER " ${secret}"`,
    `{"oauthbearer":"${secret}"}`,
    "OAUTHBEARER +/+/",
    "OAUTHBEARER=-._~+/",
    "OAUTHBEARER ErRoR==",
  ];
  const kept = [
    ["the password is set", "the password is set"],
    ["the password is not stored here", "the password is not stored here"],
    ["authorization failed for User:demo", "authorization failed for User:demo"],
    ["PLAINTEXT://:9092", "PLAINTEXT://:9092"],
    ["listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://:9093", "listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://:9093"],
    [`redis://:123/${secret}@db`, `redis://:123/${secret}@db`],
    [`pass=${secret}`, `pass=${secret}`],
    [`db_pwd=${secret}`, `db_pwd=${secret}`],
    ["SASL OAUTHBEARER authentication failed", "SASL OAUTHBEARER authentication failed"],
    ["sasl.oauthbearer.token.endpoint.url=https://idp.example.com/token", "sasl.oauthbearer.token.endpoint.url=https://idp.example.com/token"],
    ["sasl.mechanism=OAUTHBEARER: no login", "sasl.mechanism=OAUTHBEARER: no login"],
    ['--password="foo",orders', "--password=[redacted] ,orders"],
    [`{"name":"KAFKA_PASSWORD_OLD","value":"${secret}"}`, `{"name":"KAFKA_PASSWORD_OLD","value":"${secret}"}`],
    ['{"password":[redacted],"name":"orders"}', '{"password":[redacted],"name":"orders"}'],
    ['login password="a BOUNDARY pod\nnext line', "login password=[redacted]\nnext line"],
    [`password => "${secret}"`, `password =[redacted] "${secret}"`],
  ];
  for (const text of hidden) {
    const out = scrubText(text);
    assert.equal(out.includes(secret), false, `${JSON.stringify(text)} -> ${JSON.stringify(out)}`);
    if (text.includes("OAUTHBEARER")) assert.equal(out.includes("OAUTHBEARER"), true, out);
    assert.equal(scrubText(out), out, text);
  }
  assert.equal(scrubText(`\u201cpassword\u201d: \u201c${secret}\u201d`), "\u201cpassword\u201d: \u201c[redacted]\u201d");
  assert.equal(scrubText(`{"password":"a\n${secret}"}`), '{"password":[redacted]}');
  assert.equal(scrubText(`redis://:9092,${secret}/x@db`), "redis://:[redacted]@db");
  for (const [text, out] of kept) assert.equal(scrubText(text), out, text);
  assert.equal(scrubText(`https://example.com/hook?sig=${secret}.`), `https://example.com/hook?sig=[redacted].`);
  assert.equal(scrubText(`{"u":"https://example.com/hook?sig=${secret}"}`), `{"u":"https://example.com/hook?sig=[redacted]"}`);
  assert.equal(holdsClearCredential("bearer credentials expired"), false);
  assert.equal(holdsClearCredential("basic credentials have expired"), false);
  assert.equal(holdsClearCredential("authorization: Bearer expired-credentials"), false);
  const prose = await addAgentNote(await mkdtemp(path.join(tmpdir(), "ksre-auth-prose-")), "bearer credentials expired after the broker restarted", new Date("2026-12-12T08:00:00Z"));
  assert.match(prose, /bearer \[redacted\] expired after the broker restarted/);
  const mixed = ["sk", ["ab", "cd"].join("_"), "e".repeat(16)].join("-");
  assert.equal(holdsClearCredential(`see ${mixed} there`), true);
  assert.equal(scrubText(`see ${mixed} there`).includes(mixed), false);
  const outbound = outboundNoteText({ id: "note123456", text: `see ${mixed} there` });
  assert.equal(outbound.includes(mixed), false);
  assert.match(outbound, /Text withheld because it may contain a credential/);
  const dir = await mkdtemp(path.join(tmpdir(), "ksre-note-forms-"));
  try {
    const memory = path.join(dir, "memory");
    for (const text of hidden) await addAgentNote(memory, text, new Date("2026-12-12T08:00:00Z"));
    const note = await readFile(path.join(memory, "agent.md"), "utf8");
    assert.match(note, /password=\[redacted\]/);
    assert.equal(note.includes(secret), false, note);
    assert.equal(note.includes("+/+/"), false, note);
    assert.equal(note.includes("ErRoR=="), false, note);
    const plain = path.join(dir, "plain");
    await addAgentNote(plain, "the password is set. authorization failed for User:demo", new Date("2026-12-12T08:00:00Z"));
    const keptNote = await readFile(path.join(plain, "agent.md"), "utf8");
    assert.match(keptNote, /the password is set/);
    assert.match(keptNote, /authorization failed for User:demo/);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

function longValue(tail) {
  const value = `${"a".repeat(200)}${tail}`;
  assert.equal(value.length, 209);
  return value;
}

async function savedNote(text) {
  const dir = await mkdtemp(path.join(tmpdir(), "ksre-long-note-"));
  try {
    const memory = path.join(dir, "memory");
    await addAgentNote(memory, text, new Date("2026-12-12T08:00:00Z"));
    return await readFile(path.join(memory, "agent.md"), "utf8");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

test("an unquoted pwd value longer than 200 characters is not left in the note file", async () => {
  const tail = "TAILNINE!";
  const saved = await savedNote(`pwd=${longValue(tail)}`);
  assert.equal(saved.includes(tail), false, saved);
  assert.match(saved, /pwd=\[redacted\]/);
});

test("a password1 value longer than 200 characters is not left in the note file", async () => {
  const tail = "TAILNINE!";
  const saved = await savedNote(`password1=${longValue(tail)}`);
  assert.equal(saved.includes(tail), false, saved);
  assert.match(saved, /password1=\[redacted\]/);
});

test("adjacent comma-separated values longer than 200 characters are not left in the note file", async () => {
  const left = longValue("LEFTNINE!");
  const right = longValue("RIGHTNINE");
  const saved = await savedNote(`password=${left},${right}`);
  assert.equal(saved.includes("LEFTNINE!"), false, saved);
  assert.equal(saved.includes("RIGHTNINE"), false, saved);
  assert.match(saved, /password=\[redacted\]/);
});
