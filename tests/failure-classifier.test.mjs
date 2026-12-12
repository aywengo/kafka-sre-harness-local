import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readdir, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { collectCluster } from "../src/k8s.mjs";
import { appendFlag, listOpenFlags } from "../src/memory.mjs";
import { probeRegistry } from "../src/registry.mjs";
import {
  callWithClassifiedRetry,
  classifyFailure,
  FAILURE_CLASS,
  packetDirectory,
  runPiTool,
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
