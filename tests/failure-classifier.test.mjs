import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readdir, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { collectDisk } from "../src/disk.mjs";
import { collectCluster } from "../src/k8s.mjs";
import { appendFlag, listOpenFlags } from "../src/memory.mjs";
import { probeRegistry } from "../src/registry.mjs";
import { callVerifier, passEnvelope } from "../src/verifier.mjs";
import {
  callWithClassifiedRetry,
  classifyFailure,
  FAILURE_CLASS,
  FIXTURE_HINTS,
  inspectCollectorList,
  packetDirectory,
  runPiTool,
  settleFailures,
  writeFailurePacket,
} from "../src/failure-classifier.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const noWait = async () => {};
const SECRET = "Bearer super-secret-token-value";
const PEM = "-----BEGIN CERTIFICATE-----\nMIIBsynthetic\n-----END CERTIFICATE-----";

function throwStatus(status, message = `HTTP ${status}`) {
  const error = new Error(message);
  error.status = status;
  return error;
}

async function srcDigest() {
  const dir = path.join(root, "src");
  const names = (await readdir(dir)).filter((name) => name.endsWith(".mjs")).sort();
  const hash = createHash("sha256");
  for (const name of names) {
    hash.update(name);
    hash.update(await readFile(path.join(dir, name)));
  }
  return hash.digest("hex");
}

test("the four classes match the listed statuses and errno values", () => {
  assert.equal(classifyFailure({ status: 503 }).class, FAILURE_CLASS.TEMPORARY);
  assert.equal(classifyFailure({ status: 429 }).class, FAILURE_CLASS.TEMPORARY);
  assert.equal(classifyFailure({ status: 504, message: "throttled" }).retry, true);
  assert.equal(classifyFailure({ name: "AbortError", timedOut: true }).class, FAILURE_CLASS.TEMPORARY);
  assert.equal(classifyFailure({ status: 401 }).class, FAILURE_CLASS.NEEDS_HUMAN);
  assert.equal(classifyFailure({ status: 403, message: "Error 403 (Forbidden)" }).class, FAILURE_CLASS.NEEDS_HUMAN);
  assert.equal(classifyFailure({ code: "ECONNREFUSED", message: "connect ECONNREFUSED 127.0.0.1:8765" }).class, FAILURE_CLASS.NEEDS_HUMAN);
  assert.equal(classifyFailure({ message: "the token has expired" }).class, FAILURE_CLASS.NEEDS_HUMAN);
  assert.equal(classifyFailure({ status: 404 }).class, FAILURE_CLASS.BAD_ARGUMENTS);
  assert.equal(classifyFailure({ status: 400 }).class, FAILURE_CLASS.BAD_ARGUMENTS);
  assert.equal(classifyFailure({ status: 422 }).class, FAILURE_CLASS.BAD_ARGUMENTS);
  assert.equal(classifyFailure({ message: "error: unknown flag: --not-a-flag" }).class, FAILURE_CLASS.BAD_ARGUMENTS);
  assert.equal(classifyFailure({ message: "the server doesn't have a resource type kafkas" }).class, FAILURE_CLASS.BAD_ARGUMENTS);
  assert.equal(classifyFailure({ contract: "unparseable-json", message: "Unexpected token" }).class, FAILURE_CLASS.CONTRACT_VIOLATION);
  assert.equal(classifyFailure({ status: 500 }).class, FAILURE_CLASS.NEEDS_HUMAN);
  assert.equal(classifyFailure({ status: 500 }).retry, false);
  for (const item of [classifyFailure({ status: 403 }), classifyFailure({ status: 404 }), classifyFailure({ contract: "x" })]) {
    assert.equal(item.retry, false);
  }
});

test("TEMPORARY retries stop at the cap, and NEEDS_HUMAN is not tried again", async () => {
  let temporary = 0;
  const retried = await callWithClassifiedRetry(async () => {
    temporary += 1;
    throw throwStatus(503);
  }, { delay: noWait });
  assert.equal(temporary, 3);
  assert.equal(retried.ok, false);
  assert.equal(retried.failure.class, FAILURE_CLASS.TEMPORARY);
  assert.equal(retried.attempts, 3);

  let human = 0;
  const escalated = await callWithClassifiedRetry(async () => {
    human += 1;
    const error = new Error("connect ECONNREFUSED 127.0.0.1:9");
    error.code = "ECONNREFUSED";
    throw error;
  }, { delay: noWait });
  assert.equal(human, 1);
  assert.equal(escalated.failure.class, FAILURE_CLASS.NEEDS_HUMAN);

  let forbidden = 0;
  const stopped = await callWithClassifiedRetry(async () => {
    forbidden += 1;
    throw throwStatus(403, "Error 403 (Forbidden)");
  }, { delay: noWait });
  assert.equal(forbidden, 1);
  assert.equal(stopped.failure.class, FAILURE_CLASS.NEEDS_HUMAN);

  let bad = 0;
  const exact = "Error from server (NotFound): namespaces \"missing\" not found";
  const arguments_ = await callWithClassifiedRetry(async () => {
    bad += 1;
    throw new Error(exact);
  }, { delay: noWait });
  assert.equal(bad, 1);
  assert.equal(arguments_.failure.class, FAILURE_CLASS.BAD_ARGUMENTS);
  assert.equal(arguments_.error.message, exact);
});

test("a Pi tool wrapper does not retry NEEDS_HUMAN or BAD_ARGUMENTS", async () => {
  let calls = 0;
  const refused = await runPiTool("check_command", async () => {
    calls += 1;
    const error = new Error("connection refused");
    error.code = "ECONNREFUSED";
    throw error;
  }, { delay: noWait, retryCap: 2 });
  assert.equal(calls, 1);
  assert.equal(refused.failure.class, FAILURE_CLASS.NEEDS_HUMAN);
  assert.deepEqual(refused.packets, []);

  calls = 0;
  const bad = await runPiTool("check_command", async () => {
    calls += 1;
    throw throwStatus(422, "HTTP 422 unknown field");
  }, { delay: noWait });
  assert.equal(calls, 1);
  assert.equal(bad.failure.class, FAILURE_CLASS.BAD_ARGUMENTS);
  assert.equal(bad.error.message, "HTTP 422 unknown field");

  calls = 0;
  const again = await runPiTool("check_command", async () => {
    calls += 1;
    throw throwStatus(502);
  }, { delay: noWait });
  assert.equal(calls, 3);
  assert.equal(again.failure.class, FAILURE_CLASS.TEMPORARY);
});

test("pagination and a named empty Kafka are contract violations, and the packet is scrubbed", async () => {
  const before = await srcDigest();
  const outbox = await mkdtemp(path.join(tmpdir(), "failure-packet-"));
  const memory = await mkdtemp(path.join(tmpdir(), "failure-memory-"));
  const calls = [];
  const facts = await collectCluster(
    { name: "demo", kubeContext: "kind-lab", namespace: "kafka", kafka: "demo" },
    async (_bin, args) => {
      calls.push(args);
      if (args.includes("pods")) {
        return { stdout: JSON.stringify({ items: [{ metadata: { name: "demo-0" }, status: { phase: "Running" } }], metadata: { continue: "page-2" } }) };
      }
      return { stdout: JSON.stringify({ items: [] }) };
    },
    null,
    { delay: noWait },
  );
  assert.ok(facts.failures.some((item) => item.check === "named-resource-empty" && item.class === "CONTRACT_VIOLATION"));
  assert.ok(facts.failures.some((item) => item.check === "pagination-continue"));
  assert.equal(facts.lines.some((line) => /No Kafka resources/.test(line)), false);
  assert.equal(facts.errors.some((line) => line.includes("page-2")), false);
  assert.equal(facts.succeeded.includes("harness:collector/kafka"), false);
  assert.equal(facts.succeeded.includes("harness:collector/pods"), false);

  const written = await writeFailurePacket({
    ...facts.failures[0],
    message: `CONTRACT_VIOLATION named-resource-empty ${SECRET} password=hunter2 ${PEM}`,
    inputs: { context: "kind-lab", token: SECRET, note: `authorization: ${SECRET}` },
  }, {
    outbox,
    memoryDir: memory,
    recordFlag: (fields) => appendFlag(memory, fields, new Date("2026-12-12T12:00:00.000Z")),
  });
  const markdown = await readFile(written.mdPath, "utf8");
  const json = await readFile(written.jsonPath, "utf8");
  for (const body of [markdown, json]) {
    assert.equal(body.includes("super-secret-token-value"), false, body);
    assert.equal(body.includes("hunter2"), false, body);
    assert.equal(body.includes("BEGIN CERTIFICATE"), false, body);
    assert.match(body, /CONTRACT_VIOLATION/);
    assert.match(body, /named-resource-empty/);
    assert.match(body, /\[redacted\]/);
  }
  assert.equal(path.basename(path.dirname(written.mdPath)), "failures");
  const flags = await listOpenFlags(memory);
  assert.equal(flags.length, 1);
  assert.equal(flags[0].kind, "gap");
  assert.match(flags[0].detail, /Packet /);
  assert.equal(flags[0].detail.includes("super-secret-token-value"), false);
  assert.equal(await srcDigest(), before);
  assert.equal(calls.length, 3);
});

test("a contract packet stays inside the sandbox workdir and does not rewrite src", async () => {
  const before = await srcDigest();
  const sandbox = await mkdtemp(path.join(tmpdir(), "failure-sandbox-"));
  const outside = await mkdtemp(path.join(tmpdir(), "failure-outside-"));
  const written = await writeFailurePacket({
    class: "CONTRACT_VIOLATION",
    collector: "kafka",
    check: "pagination-continue",
    message: "CONTRACT_VIOLATION pagination-continue",
    inputs: { name: "demo" },
  }, {
    outbox: outside,
    env: { KAFKA_SRE_SANDBOX_WORKDIR: sandbox },
  });
  assert.equal(written.mdPath.startsWith(sandbox), true, written.mdPath);
  assert.equal(written.jsonPath.startsWith(sandbox), true);
  assert.deepEqual(await readdir(outside), []);
  assert.equal(packetDirectory(outside, { KAFKA_SRE_SANDBOX_WORKDIR: sandbox }).startsWith(sandbox), true);
  assert.equal(await srcDigest(), before);
  const srcNames = await readdir(path.join(root, "src"));
  assert.equal(srcNames.some((name) => name.endsWith(".mjs") && name.includes("patched")), false);
});

test("registry HTTP 403 is not retried, and a non-list body is a contract violation", async () => {
  let forbidden = 0;
  const blocked = await probeRegistry("http://127.0.0.1:8081", async () => {
    forbidden += 1;
    return { ok: false, status: 403, json: async () => ({}) };
  }, { delay: noWait });
  assert.equal(forbidden, 1);
  assert.match(blocked.lines[0], /HTTP 403/);
  assert.equal(blocked.failures[0].class, FAILURE_CLASS.NEEDS_HUMAN);

  let blip = 0;
  const temporary = await probeRegistry("http://127.0.0.1:8081", async () => {
    blip += 1;
    return { ok: false, status: 503, json: async () => ({}) };
  }, { delay: noWait });
  assert.equal(blip, 3);
  assert.match(temporary.lines[0], /HTTP 503/);

  const odd = await probeRegistry("http://127.0.0.1:8081", async () => ({
    ok: true,
    status: 200,
    json: async () => ({ subjects: "orders-value" }),
  }), { delay: noWait });
  assert.match(odd.lines[0], /response was not a subject list/);
  assert.equal(odd.failures[0].class, FAILURE_CLASS.CONTRACT_VIOLATION);
  assert.equal(odd.failures[0].check, "registry-subject-list");
});

test("kubectl's 429 and 503 reason words are TEMPORARY and are retried up to the cap", async () => {
  const messages = [
    "Error from server (TooManyRequests): the server has received too many requests and has asked us to try again later",
    "error: too many requests",
    "Error from server (ServiceUnavailable): the server is currently unable to handle the request",
    "error: service unavailable",
  ];
  for (const message of messages) {
    const failure = classifyFailure({ message, exitCode: 1 });
    assert.equal(failure.class, FAILURE_CLASS.TEMPORARY, message);
    assert.equal(failure.retry, true, message);
  }
  // An auth error stays with a human even when the server also says it is busy.
  assert.equal(classifyFailure({ message: "Error from server (Forbidden): service unavailable" }).class, FAILURE_CLASS.NEEDS_HUMAN);

  let calls = 0;
  const facts = await collectCluster(
    { name: "demo", kubeContext: "kind-lab", namespace: "kafka", kafka: "demo" },
    async () => {
      calls += 1;
      const error = new Error("Command failed: kubectl get kafka");
      error.code = 1;
      error.stderr = messages[0];
      throw error;
    },
    new Set(["kafka"]),
    { delay: noWait },
  );
  assert.equal(calls, 3);
  assert.equal(facts.failures[0].class, FAILURE_CLASS.TEMPORARY);
});

test("null, a scalar and a bare array are list-shape violations, and a plain object with no items is an empty list", () => {
  for (const body of [null, undefined, "items", 7, [], [{ metadata: { name: "demo-0" } }]]) {
    const violations = inspectCollectorList(body, { kind: "pod" });
    assert.equal(violations.length, 1, JSON.stringify(body));
    assert.equal(violations[0].class, FAILURE_CLASS.CONTRACT_VIOLATION);
    assert.equal(violations[0].check, "list-shape");
    assert.equal(violations[0].hint, FIXTURE_HINTS.pod);
  }
  assert.deepEqual(inspectCollectorList({}, { kind: "pod" }), []);
  assert.deepEqual(inspectCollectorList({ items: [] }, { kind: "event" }), []);
  assert.equal(inspectCollectorList({ items: "x" }, { kind: "pod" })[0].check, "list-shape");
  // A named Kafka is still not healthy when the object has no items.
  assert.equal(inspectCollectorList({}, { kind: "kafka", name: "demo" })[0].check, "named-resource-empty");
});

test("a kubectl body that is null is not summarized as an empty namespace", async () => {
  const facts = await collectCluster(
    { name: "demo", kubeContext: "kind-lab", namespace: "kafka" },
    async () => ({ stdout: "null" }),
    new Set(["pods"]),
    { delay: noWait },
  );
  assert.equal(facts.source, "unread");
  assert.deepEqual(facts.lines, []);
  assert.equal(facts.failures[0].check, "list-shape");
  assert.deepEqual(facts.succeeded, []);
});

test("unparseable kubectl JSON names the fixture of the resource kind that was read", async () => {
  const outbox = await mkdtemp(path.join(tmpdir(), "failure-kind-"));
  const facts = await collectCluster(
    { name: "demo", kubeContext: "kind-lab", namespace: "kafka", kafka: "demo", kafkaConnect: [{ name: "connect" }] },
    async () => ({ stdout: "<html>not json</html>" }),
    null,
    { delay: noWait },
  );
  assert.deepEqual(facts.failures.map((item) => item.collector), ["kafka", "pod", "event", "kafkaconnect", "kafkaconnector"]);
  for (const failure of facts.failures) {
    assert.equal(failure.class, FAILURE_CLASS.CONTRACT_VIOLATION);
    assert.equal(failure.check, "unparseable-json");
    assert.equal(failure.hint, FIXTURE_HINTS[failure.collector]);
  }
  const packets = await settleFailures(facts.failures, { outbox });
  assert.equal(packets.length, 5);
  assert.equal(packets[0].packet.hint, FIXTURE_HINTS.kafka);
  assert.equal(packets[4].packet.hint, FIXTURE_HINTS.kafkaconnector);
  assert.match(await readFile(packets[1].mdPath, "utf8"), /fixtures\/collector\/.*\/pod\.json/);
});

const DISK_ENV = {
  name: "stg",
  kubeContext: "gke_stg-example-123456_us-central1_stg-example-cluster-gke",
  namespace: "strimzi-kafka",
  kafka: "kraft-cluster",
  diskForecastHours: 24,
};
const DISK_POD = "kraft-cluster-broker-0";
const GIB = 1024 ** 3;

function diskStubs({ pods, history }) {
  const latest = (url) => ({ timeSeries: [{
    metric: { labels: { persistentvolumeclaim: `data-0-${DISK_POD}` } },
    points: [{ value: { doubleValue: (String(url).includes("available") ? 480 : 800) * GIB }, interval: { endTime: "2026-12-12T12:00:00Z" } }],
  }] });
  return {
    execImpl: async () => ({ stdout: pods }),
    fetchImpl: async (url) => {
      if (history && new URL(String(url)).searchParams.has("aggregation.alignmentPeriod")) return history();
      return { ok: true, status: 200, json: async () => latest(url) };
    },
    token: async () => "ya29.synthetic-access-token-value-0123456789",
    delay: noWait,
    now: new Date("2026-12-12T12:05:00Z"),
  };
}

const DISK_PODS = JSON.stringify({ items: [{ metadata: { name: DISK_POD, labels: { "strimzi.io/pool-name": "broker" } } }] });

test("collectDisk reports a partial or misshapen broker pod list as a contract violation", async () => {
  const partial = await collectDisk(DISK_ENV, diskStubs({
    pods: JSON.stringify({ ...JSON.parse(DISK_PODS), metadata: { continue: "page-2-token" } }),
  }));
  assert.deepEqual(partial.lines, []);
  assert.match(partial.gaps[0], /broker pods could not be listed \(CONTRACT_VIOLATION pagination-continue/);
  assert.equal(partial.failures.length, 1);
  assert.equal(partial.failures[0].class, FAILURE_CLASS.CONTRACT_VIOLATION);
  assert.equal(partial.failures[0].check, "pagination-continue");
  assert.equal(partial.failures[0].collector, "disk");
  assert.equal(partial.failures[0].environment, "stg");
  assert.equal(JSON.stringify(partial).includes("page-2-token"), false);

  for (const pods of ["null", "[]"]) {
    const odd = await collectDisk(DISK_ENV, diskStubs({ pods }));
    assert.equal(odd.failures[0].check, "list-shape", pods);
    assert.equal(odd.failures[0].class, FAILURE_CLASS.CONTRACT_VIOLATION);
  }

  // A pod with no status is fine here: the disk check reads names and labels only.
  const fine = await collectDisk({ ...DISK_ENV, diskForecastHours: 0 }, diskStubs({ pods: DISK_PODS }));
  assert.equal(fine.lines.length, 1);
  assert.deepEqual(fine.failures, []);
});

test("collectDisk keeps a contract violation from the history read, and still reports the reading", async () => {
  const broken = await collectDisk(DISK_ENV, diskStubs({
    pods: DISK_PODS,
    history: () => ({ ok: true, status: 200, json: async () => { throw new SyntaxError("Unexpected token <"); } }),
  }));
  assert.equal(broken.lines.length, 1);
  assert.match(broken.gaps.at(-1), /Disk growth was not forecast: Cloud Monitoring returned a body that was not JSON/);
  assert.equal(broken.failures.length, 1);
  assert.equal(broken.failures[0].class, FAILURE_CLASS.CONTRACT_VIOLATION);
  assert.equal(broken.failures[0].check, "unparseable-json");
  assert.equal(broken.failures[0].collector, "disk");
  assert.equal(broken.failures[0].hint, FIXTURE_HINTS.disk);

  // A history read that fails for another reason is a note, not a packet.
  const denied = await collectDisk(DISK_ENV, diskStubs({
    pods: DISK_PODS,
    history: () => ({ ok: false, status: 403, json: async () => ({ error: { message: "denied" } }) }),
  }));
  assert.equal(denied.lines.length, 1);
  assert.match(denied.gaps.at(-1), /Disk growth was not forecast/);
  assert.deepEqual(denied.failures, []);
});

test("an HTTP 200 verifier reply that fails closed carries a verifier-envelope contract failure and gets a packet", async () => {
  const args = { command: ["kubectl", "--context", "kind-lab", "get", "pods", "-n", "kafka"] };
  const answer = (text, status = 200) => ({ fetchImpl: async () => ({ ok: status === 200, status, text: async () => text }) });
  const drifted = { ...passEnvelope("check_command"), ontology: { ...passEnvelope("check_command").ontology, git_commit: "0".repeat(40) } };
  const cases = [
    ["malformed-reply", JSON.stringify({ api_version: "2", tool: "check_command" })],
    ["malformed-reply", JSON.stringify({ ...passEnvelope("check_command"), note: "SYNTHETIC-SECRET-MARKER-CLASSIFIER" })],
    ["malformed-reply", JSON.stringify({ ...passEnvelope("check_command"), pad: "x".repeat(300000) })],
    ["unknown-schema-or-version", JSON.stringify(drifted)],
  ];
  for (const [mode, text] of cases) {
    const reply = await callVerifier("check_command", args, answer(text));
    assert.equal(reply.envelope.result.failure_mode, mode);
    assert.equal(reply.envelope.result.verdict, "block");
    assert.equal(reply.failure.class, FAILURE_CLASS.CONTRACT_VIOLATION, mode);
    assert.equal(reply.failure.check, "verifier-envelope");
    assert.equal(reply.failure.collector, "verifier");
    assert.equal(reply.failure.status, 200);
    assert.equal(reply.failure.message.includes("SYNTHETIC-SECRET-MARKER"), false);
  }

  const good = await callVerifier("check_command", args, answer(JSON.stringify(passEnvelope("check_command"))));
  assert.equal(good.envelope.result.verdict, "pass");
  assert.equal(good.failure, null);

  // A marker on another status keeps the class of that status.
  const refused = await callVerifier("check_command", args, answer(cases[1][1], 403));
  assert.equal(refused.failure.class, FAILURE_CLASS.NEEDS_HUMAN);

  const outbox = await mkdtemp(path.join(tmpdir(), "failure-envelope-"));
  let calls = 0;
  const wrapped = await runPiTool("check_command", () => {
    calls += 1;
    return callVerifier("check_command", args, answer(cases[1][1]));
  }, { retryCap: 0, delay: noWait, outbox });
  assert.equal(calls, 1);
  assert.equal(wrapped.envelope.result.failure_mode, "malformed-reply");
  assert.equal(wrapped.packets.length, 1);
  assert.equal(wrapped.packets[0].packet.check, "verifier-envelope");
  assert.equal(wrapped.packets[0].packet.hint, FIXTURE_HINTS.verifier);
  const markdown = await readFile(wrapped.packets[0].mdPath, "utf8");
  assert.match(markdown, /CONTRACT_VIOLATION verifier-envelope/);
  assert.equal(markdown.includes("SYNTHETIC-SECRET-MARKER"), false);
});
