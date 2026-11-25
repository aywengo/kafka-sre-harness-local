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
  rootCauseOf,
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

// Shaped like a real failed BigQuery sink task on staging: a generic wrapper
// first, the actual cause at the bottom of the chain, stack frames between.
const BQ_TRACE = [
  "org.apache.kafka.connect.errors.ConnectException: Exiting WorkerSinkTask due to unrecoverable exception.",
  "\tat org.apache.kafka.connect.runtime.WorkerSinkTask.deliverMessages(WorkerSinkTask.java:636)",
  "Caused by: com.wepay.kafka.connect.bigquery.exception.BigQueryConnectException: A write thread has failed with an unrecoverable error",
  "\tat com.wepay.kafka.connect.bigquery.write.batch.KCBQThreadPoolExecutor.maybeThrowEncounteredErrors(KCBQThreadPoolExecutor.java:108)",
  "Caused by: Failed to write rows to GCS",
  "Caused by: java.lang.IllegalStateException: Cannot perform union operation on two fields having different datatypes. Field name is 'lines' and datatypes are 'RECORD' and 'STRING'.",
  "\t... 3 more",
].join("\n");

test("rootCauseOf prefers the deepest Caused by over the generic wrapper line", () => {
  assert.equal(
    rootCauseOf(BQ_TRACE),
    "java.lang.IllegalStateException: Cannot perform union operation on two fields having different datatypes. Field name is 'lines' and datatypes are 'RECORD' and 'STRING'.",
  );
  // No cause chain: fall back to the first line, with an ellipsis when more follows.
  assert.equal(rootCauseOf("java.lang.OutOfMemoryError: heap\n\tat X.y(X.java:1)"), "java.lang.OutOfMemoryError: heap…");
  assert.equal(rootCauseOf("java.lang.OutOfMemoryError: heap"), "java.lang.OutOfMemoryError: heap");
  assert.equal(rootCauseOf(""), "");
  assert.equal(rootCauseOf(undefined), "");
  assert.equal(rootCauseOf("Caused by: " + "x".repeat(400)).length, 241);
});

test("a failed connector shows its real cause, and tasks failing the same way share one entry", () => {
  const lines = summarizeKafkaConnector({
    items: [{
      metadata: { name: "sink" },
      status: {
        conditions: [],
        connectorStatus: {
          connector: { state: "RUNNING" },
          tasks: [
            { id: 0, state: "FAILED", trace: BQ_TRACE },
            { id: 1, state: "FAILED", trace: BQ_TRACE },
            { id: 2, state: "FAILED", trace: BQ_TRACE },
            { id: 3, state: "FAILED" },
            { id: 4, state: "RUNNING" },
          ],
        },
      },
    }],
  });
  const line = lines[0];
  assert.match(line, /task-0, task-1, task-2 FAILED: java\.lang\.IllegalStateException: Cannot perform union operation/);
  assert.match(line, /task-3 FAILED$/, "a task with no trace stays on its own");
  assert.equal(line.includes("Exiting WorkerSinkTask"), false, "the generic wrapper is not what gets shown");
  assert.equal((line.match(/Cannot perform union/g) ?? []).length, 1, "the shared cause appears once, not three times");
});

test("a connector line says which Connect cluster it belongs to, so same-named connectors differ", () => {
  const failing = (connect, namespace) => ({
    metadata: { name: "orders-sink", namespace, labels: { "strimzi.io/cluster": connect } },
    status: {
      conditions: [{ type: "Ready", status: "True" }],
      connectorStatus: { connector: { state: "RUNNING" }, tasks: [{ id: 0, state: "FAILED", trace: "Caused by: boom" }] },
    },
  });
  const lines = summarizeKafkaConnector({ items: [failing("east-connect", "strimzi-connect-east"), failing("west-connect", "strimzi-connect-west")] });
  assert.match(lines[0], /^KafkaConnector orders-sink \(east-connect\) Ready=True/);
  assert.match(lines[1], /^KafkaConnector orders-sink \(west-connect\) Ready=True/);
  assert.notEqual(lines[0], lines[1], "two different connectors are two different lines");
  // Without the label (an older server, a fixture) the line is as it always was.
  const plain = summarizeKafkaConnector({ items: [{ metadata: { name: "x" }, status: { conditions: [{ type: "Ready", status: "True" }], connectorStatus: { connector: { state: "RUNNING" }, tasks: [] } } }] });
  assert.match(plain[0], /^KafkaConnector x Ready=True/);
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
