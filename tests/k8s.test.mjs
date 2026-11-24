import assert from "node:assert/strict";
import test from "node:test";
import { classifyArgv } from "../src/policy.mjs";
import {
  collectCluster,
  collectObserved,
  redact,
  summarizeKafka,
  summarizeKafkaConnect,
  summarizeKafkaConnector,
} from "../src/k8s.mjs";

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

test("a named Strimzi Kafka is collected without its neighbors", async () => {
  const calls = [];
  const facts = await collectCluster(
    { name: "demo", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo" },
    async (_bin, args) => {
      calls.push(args);
      if (args.includes("pods")) return { stdout: JSON.stringify({ items: [] }) };
      if (args.includes("events")) {
        return {
          stdout: JSON.stringify({
            items: [
              { type: "Warning", reason: "Unhealthy", message: "demo", involvedObject: { name: "demo-broker-0" } },
              { type: "Warning", reason: "Unhealthy", message: "other", involvedObject: { name: "other-broker-0" } },
            ],
          }),
        };
      }
      return {
        stdout: JSON.stringify({
          items: [
            { metadata: { name: "demo" }, status: { kafkaVersion: "4.0.0", conditions: [{ type: "Ready", status: "True" }] } },
            { metadata: { name: "other" }, status: { kafkaVersion: "4.0.0", conditions: [{ type: "Ready", status: "False", reason: "NotReady" }] } },
          ],
        }),
      };
    },
  );
  const text = facts.lines.join("\n");
  assert.match(text, /Kafka demo/);
  assert.equal(text.includes("Kafka other"), false);
  assert.match(text, /demo-broker-0/);
  assert.equal(text.includes("other-broker-0"), false);
  assert.equal(calls.some((args) => args.includes("strimzi.io/cluster=demo")), true);
});

test("a KafkaConnect cluster reports replica counts and Ready", () => {
  const ready = summarizeKafkaConnect({
    items: [{ metadata: { name: "connect-cluster" }, spec: { replicas: 2 }, status: { replicas: 2, conditions: [{ type: "Ready", status: "True" }] } }],
  });
  assert.match(ready[0], /KafkaConnect connect-cluster replicas 2\/2, Ready=True/);

  const notReady = summarizeKafkaConnect({
    items: [{ metadata: { name: "connect-cluster" }, spec: { replicas: 2 }, status: { replicas: 1, conditions: [{ type: "Ready", status: "False", reason: "NotReady" }] } }],
  });
  assert.match(notReady[0], /replicas 1\/2/);
  assert.match(notReady[0], /Ready=False \(NotReady\)/);

  assert.deepEqual(summarizeKafkaConnect({ items: [] }), ["No KafkaConnect resources in this namespace."]);
});

test("a KafkaConnector reports Ready, connector state, and failed tasks", () => {
  const healthy = summarizeKafkaConnector({
    items: [{
      metadata: { name: "sink-connector" },
      status: {
        conditions: [{ type: "Ready", status: "True" }],
        connectorStatus: { connector: { state: "RUNNING" }, tasks: [{ id: 0, state: "RUNNING" }, { id: 1, state: "RUNNING" }] },
      },
    }],
  });
  assert.match(healthy[0], /KafkaConnector sink-connector Ready=True, connector state RUNNING, tasks 2\/2 running/);

  const failing = summarizeKafkaConnector({
    items: [{
      metadata: { name: "sink-connector" },
      status: {
        conditions: [{ type: "Ready", status: "True" }],
        connectorStatus: { connector: { state: "RUNNING" }, tasks: [{ id: 0, state: "RUNNING" }, { id: 1, state: "FAILED" }] },
      },
    }],
  });
  assert.match(failing[0], /tasks not ready: task-1 FAILED/);
  assert.match(failing[0], /not ready/i);

  assert.deepEqual(summarizeKafkaConnector({ items: [] }), ["No KafkaConnector resources in this namespace."]);
});

test("a failed task's trace is surfaced, truncated to its first line", () => {
  const trace = "org.apache.kafka.connect.errors.ConnectException: Failed to find any class that implements Connector\n\tat org.apache.kafka.connect.runtime.isolation.Plugins.newConnector(Plugins.java:103)\n\tat org.apache.kafka.connect.runtime.Worker.startTask(Worker.java:579)";
  const lines = summarizeKafkaConnector({
    items: [{
      metadata: { name: "sink-connector" },
      status: {
        conditions: [{ type: "Ready", status: "True" }],
        connectorStatus: { connector: { state: "RUNNING" }, tasks: [{ id: 0, state: "FAILED", trace }] },
      },
    }],
  });
  assert.match(lines[0], /task-0 FAILED: org\.apache\.kafka\.connect\.errors\.ConnectException: Failed to find any class that implements Connector…/);
  assert.equal(lines[0].includes("Plugins.newConnector"), false);

  const noTrace = summarizeKafkaConnector({
    items: [{
      metadata: { name: "sink-connector" },
      status: {
        conditions: [{ type: "Ready", status: "True" }],
        connectorStatus: { connector: { state: "RUNNING" }, tasks: [{ id: 0, state: "FAILED" }] },
      },
    }],
  });
  assert.match(noTrace[0], /task-0 FAILED(?!:)/);

  const longSingleLine = summarizeKafkaConnector({
    items: [{
      metadata: { name: "sink-connector" },
      status: {
        conditions: [{ type: "Ready", status: "True" }],
        connectorStatus: { connector: { state: "RUNNING" }, tasks: [{ id: 0, state: "FAILED", trace: "x".repeat(400) }] },
      },
    }],
  });
  assert.equal(longSingleLine[0].includes("x".repeat(240) + "…"), true);
  assert.equal(longSingleLine[0].includes("x".repeat(241)), false);
});

test("collectCluster adds no extra calls when kafkaConnect is unset", async () => {
  const calls = [];
  await collectCluster(
    { name: "demo", kubeContext: "kind-strimzi", namespace: "kafka" },
    async (bin, args) => {
      calls.push(args);
      return { stdout: JSON.stringify({ items: [] }) };
    },
  );
  assert.equal(calls.length, 3);
});

test("collectCluster fetches KafkaConnect and KafkaConnector per configured name", async () => {
  const calls = [];
  const facts = await collectCluster(
    { name: "demo", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo", kafkaConnect: [{ name: "connect-cluster", namespace: "strimzi-connect" }] },
    async (_bin, args) => {
      calls.push(args);
      if (args.includes("kafkaconnect")) {
        return {
          stdout: JSON.stringify({
            items: [{
              metadata: { name: "connect-cluster" },
              spec: { replicas: 1 },
              status: { replicas: 1, conditions: [{ type: "Ready", status: "True" }] },
            }],
          }),
        };
      }
      if (args.includes("kafkaconnector")) {
        return {
          stdout: JSON.stringify({
            items: [{
              metadata: { name: "sink-connector" },
              status: {
                conditions: [{ type: "Ready", status: "True" }],
                connectorStatus: { connector: { state: "RUNNING" }, tasks: [{ id: 0, state: "FAILED" }] },
              },
            }],
          }),
        };
      }
      return { stdout: JSON.stringify({ items: [] }) };
    },
  );
  assert.equal(calls.length, 5);
  const connectCall = calls.find((args) => args.includes("kafkaconnect"));
  const connectorCall = calls.find((args) => args.includes("kafkaconnector") && args.includes("strimzi.io/cluster=connect-cluster"));
  assert.ok(connectCall);
  assert.ok(connectorCall);
  // The KafkaConnect cluster's own namespace is used, not the Kafka cluster's.
  assert.deepEqual(connectCall.slice(0, 4), ["--context", "kind-strimzi", "-n", "strimzi-connect"]);
  assert.deepEqual(connectorCall.slice(0, 4), ["--context", "kind-strimzi", "-n", "strimzi-connect"]);
  const text = facts.lines.join("\n");
  assert.match(text, /KafkaConnector sink-connector/);
  assert.match(text, /tasks not ready: task-0 FAILED/);
});

test("a ready cluster is described without a failure word", () => {
  const lines = summarizeKafka({
    items: [{ metadata: { name: "demo" }, status: { kafkaVersion: "4.0.0", conditions: [{ type: "Ready", status: "True" }] } }],
  });
  assert.match(lines[0], /Ready=True/);
  assert.equal(/not ready/i.test(lines[0]), false);
});
