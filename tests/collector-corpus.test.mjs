import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { collectCluster } from "../src/k8s.mjs";

// Assembled from the object shapes collectCluster already summarizes.
// Not captured from a live cluster. The filenames carry the apiVersion of each object.
const corpus = path.join(path.dirname(fileURLToPath(import.meta.url)), "fixtures", "collector");
const FILES = {
  kafka: "kafka.strimzi.io_v1beta2_kafka.json",
  pods: "v1_pod.json",
  events: "v1_event.json",
  kafkaconnect: "kafka.strimzi.io_v1beta2_kafkaconnect.json",
  kafkaconnector: "kafka.strimzi.io_v1beta2_kafkaconnector.json",
};
const TASK_CAUSE = "org.apache.kafka.connect.errors.ConnectException: sink failed for topic orders";

const CLUSTER = {
  name: "demo",
  kubeContext: "corpus",
  namespace: "kafka",
  kafka: "demo",
  kafkaConnect: [
    { name: "connect-a", namespace: "connect-a" },
    { name: "connect-b", namespace: "connect-b" },
  ],
};

async function loadList(kind) {
  return JSON.parse(await readFile(path.join(corpus, FILES[kind]), "utf8"));
}

test("collectCluster keeps Ready, a not-ready pod, a Warning, a failed task trace, and a second Connect namespace", async () => {
  const kafka = await loadList("kafka");
  const connectors = await loadList("kafkaconnector");
  const connects = await loadList("kafkaconnect");
  assert.equal(kafka.items[0].apiVersion, "kafka.strimzi.io/v1beta2");
  assert.equal(kafka.items[0].status.conditions.find((condition) => condition.type === "Ready").status, "True");
  assert.deepEqual(connects.items.map((item) => item.metadata.namespace).sort(), ["connect-a", "connect-b"]);
  const failed = connectors.items.find((item) => item.metadata.name === "orders-sink");
  assert.match(failed.status.connectorStatus.tasks[0].trace, new RegExp(`Caused by: ${TASK_CAUSE.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}`));

  const calls = [];
  const facts = await collectCluster(CLUSTER, async (_bin, args) => {
    calls.push(args);
    const kind = args[args.indexOf("get") + 1];
    const namespace = args[args.indexOf("-n") + 1];
    const list = await loadList(kind);
    const items = list.items.filter((item) => item.metadata?.namespace === namespace);
    return { stdout: JSON.stringify({ ...list, items }) };
  });

  assert.equal(facts.source, "live");
  assert.deepEqual(facts.errors, []);
  const lines = facts.lines;
  assert.ok(lines.includes("Kafka demo version 3.9.0, Ready=True"), lines.join("\n"));
  assert.ok(lines.includes("Pod demo-kafka-0 phase Running, not ready: kafka CrashLoopBackOff restarts 7"), lines.join("\n"));
  assert.ok(lines.includes("Warning BackOff on demo-kafka-0: Back-off restarting failed container"), lines.join("\n"));
  assert.ok(lines.includes("KafkaConnect connect-a replicas 2/2, Ready=True"), lines.join("\n"));
  assert.ok(lines.includes("KafkaConnect connect-b replicas 1/1, Ready=True"), lines.join("\n"));
  assert.ok(lines.includes(`KafkaConnector orders-sink (connect-a) Ready=False, connector state RUNNING, tasks not ready: task-0 FAILED: ${TASK_CAUSE}`), lines.join("\n"));
  assert.ok(lines.includes("KafkaConnector mirror-source (connect-b) Ready=True, connector state RUNNING, tasks 1/1 running"), lines.join("\n"));
  assert.ok(calls.some((args) => args.includes("-n") && args[args.indexOf("-n") + 1] === "connect-b" && args.includes("kafkaconnect")));
  assert.ok(calls.some((args) => args.includes("-n") && args[args.indexOf("-n") + 1] === "connect-a" && args.includes("kafkaconnector")));
});
