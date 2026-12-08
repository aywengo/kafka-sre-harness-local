import assert from "node:assert/strict";
import { readFile, readdir } from "node:fs/promises";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { collectCluster } from "../src/k8s.mjs";

// Assembled from the object shapes collectCluster already summarizes.
// Not captured from a live apiserver. The folder names the Strimzi apiVersion
// and the Kafka version those shapes use.
const corpus = path.join(path.dirname(fileURLToPath(import.meta.url)), "fixtures", "collector", "kafka.strimzi.io-v1beta2-kafka-3.9.0");
const FILES = {
  kafka: "kafka.json",
  pods: "pod.json",
  events: "event.json",
  kafkaconnect: "kafkaconnect.json",
  kafkaconnector: "kafkaconnector.json",
};
const TASK_CAUSE = "org.apache.kafka.connect.errors.ConnectException: sink failed for topic orders";
const CERTIFICATE_MARKER = "SHOULD_NOT_APPEAR";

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
  assert.equal(path.basename(corpus), "kafka.strimzi.io-v1beta2-kafka-3.9.0");
  const names = await readdir(corpus);
  const bundled = (await Promise.all(names.map((name) => readFile(path.join(corpus, name), "utf8")))).join("\n");
  assert.match(bundled, /synthetic-broker\.example\.invalid/);
  assert.match(bundled, /synthetic-project-demo/);
  assert.match(bundled, /192\.0\.2\.10/);
  assert.match(bundled, /192\.0\.2\.30/);

  const kafka = await loadList("kafka");
  const connectors = await loadList("kafkaconnector");
  const connects = await loadList("kafkaconnect");
  assert.equal(kafka.items[0].apiVersion, "kafka.strimzi.io/v1beta2");
  assert.equal(kafka.items[0].status.kafkaVersion, "3.9.0");
  assert.equal(kafka.items[0].spec.clusterCa.certificate, CERTIFICATE_MARKER);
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
  const lines = facts.lines.join("\n");
  assert.equal(lines.includes(CERTIFICATE_MARKER), false);
  assert.ok(lines.includes("Kafka demo version 3.9.0, Ready=True"), lines);
  assert.ok(lines.includes("Pod demo-kafka-0 phase Running, not ready: kafka CrashLoopBackOff restarts 7"), lines);
  assert.ok(lines.includes("Warning BackOff on demo-kafka-0: Back-off restarting failed container"), lines);
  assert.ok(lines.includes("KafkaConnect connect-a replicas 2/2, Ready=True"), lines);
  assert.ok(lines.includes("KafkaConnect connect-b replicas 1/1, Ready=True"), lines);
  assert.ok(lines.includes(`KafkaConnector orders-sink (connect-a) Ready=False, connector state RUNNING, tasks not ready: task-0 FAILED: ${TASK_CAUSE}`), lines);
  assert.ok(lines.includes("KafkaConnector mirror-source (connect-b) Ready=True, connector state RUNNING, tasks 1/1 running"), lines);
  assert.ok(calls.some((args) => args.includes("-n") && args[args.indexOf("-n") + 1] === "connect-b" && args.includes("kafkaconnect")));
  assert.ok(calls.some((args) => args.includes("-n") && args[args.indexOf("-n") + 1] === "connect-a" && args.includes("kafkaconnector")));
});
