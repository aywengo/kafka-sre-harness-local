import assert from "node:assert/strict";
import test from "node:test";
import { classifyArgv } from "../src/policy.mjs";
import { collectCluster, collectObserved, redact, summarizeKafka } from "../src/k8s.mjs";

const observed = {
  kafka: {
    items: [{
      metadata: { name: "demo" },
      spec: { clusterCa: { certificate: "SHOULD_NOT_APPEAR" } },
      status: { kafkaVersion: "4.0.0", conditions: [{ type: "Ready", status: "False", reason: "NotReady", message: "Under-replicated partitions" }] },
    }],
  },
  pods: {
    items: [{
      metadata: { name: "demo-broker-0" },
      status: { phase: "Running", containerStatuses: [{ name: "kafka", ready: false, restartCount: 4, state: { waiting: { reason: "CrashLoopBackOff" } } }] },
    }],
  },
  events: { items: [] },
};

test("observed facts keep conditions and drop certificates", () => {
  const facts = collectObserved(observed);
  const text = facts.lines.join("\n");
  assert.match(text, /Ready=False/);
  assert.match(text, /CrashLoopBackOff/);
  assert.equal(text.includes("SHOULD_NOT_APPEAR"), false);
});

test("redact drops certificate, token, password, and keystore fields", () => {
  const clean = redact({
    certificate: "CERT",
    token: "TOK",
    password: "PW",
    keystore: { password: "NESTED" },
    message: "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----",
    note: "Under-replicated partitions",
    kafkaVersion: "4.0.0",
  });
  const text = JSON.stringify(clean);
  assert.equal(text.includes("CERT"), false);
  assert.equal(text.includes("TOK"), false);
  assert.equal(text.includes("PW"), false);
  assert.equal(text.includes("NESTED"), false);
  assert.equal(text.includes("BEGIN CERTIFICATE"), false);
  assert.equal(clean.note, "Under-replicated partitions");
  assert.equal(clean.kafkaVersion, "4.0.0");
  assert.equal(clean.message, "[redacted]");
});

test("collector commands are read-only kubectl gets", async () => {
  const calls = [];
  const facts = await collectCluster(
    { name: "demo", kubeContext: "kind-strimzi", namespace: "kafka" },
    async (bin, args) => {
      calls.push([bin, ...args]);
      return { stdout: JSON.stringify({ items: [] }) };
    },
  );
  assert.equal(facts.source, "live");
  assert.equal(calls.length, 3);
  for (const argv of calls) {
    const decision = classifyArgv(argv);
    assert.equal(decision.allow, true, argv.join(" "));
    assert.equal(argv[0], "kubectl");
    assert.equal(argv.includes("get"), true);
  }
});

test("a ready cluster is described without a failure word", () => {
  const lines = summarizeKafka({
    items: [{ metadata: { name: "demo" }, status: { kafkaVersion: "4.0.0", conditions: [{ type: "Ready", status: "True" }] } }],
  });
  assert.match(lines[0], /Ready=True/);
  assert.equal(/not ready/i.test(lines[0]), false);
});
