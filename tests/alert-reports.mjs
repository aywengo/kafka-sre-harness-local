import http from "node:http";
import { once } from "node:events";

// PagerDuty supplies only a title. Use neutral names on the other paths so
// the same text must determine the playbook on all three.
export const claimReports = [
  ["LabelOnly", "Playbook: pod-not-ready.", "none"],
  ["LabelAndSignal", "Playbook: pod-not-ready. Consumer lag rising.", "consumer-lag"],
  ["NamedPod", "Pod kafka-0 is not ready.", "pod-not-ready"],
  ["NamedBroker", "Broker kafka-1 is down.", "pod-not-ready"],
  ["ReadyPod", "Pod kafka-0 is ready.", "none"],
  ["OnlineBroker", "Broker kafka-1 is not down.", "none"],
  ["NegatedBroker", "No broker kafka-1 is down and consumer lag rising.", "consumer-lag"],
  ["RegistryLabel", "Playbook: schema-registry.", "none"],
  ["HealthLabel", "Playbook: strimzi-health.", "none"],
  ["OffsetLabel", "Playbook: consumer-lag.", "none"],
];

export const alertReports = [
  ...claimReports,
  ["ZeroDecimal", "Consumer lag: 0.0 seconds.", "none"],
  ["Fraction", "Consumer lag: 0.8 seconds.", "consumer-lag"],
  ["PartitionId", "Under-replicated partition 0 on orders.events.", "strimzi-health"],
  ["PartitionList", "Under-replicated partitions 0, 1 and 2.", "strimzi-health"],
  ["BrokerId", "Broker orders-kafka-2 is down.", "pod-not-ready"],
  ["PodId", "Pod orders-kafka-0 is not ready.", "pod-not-ready"],
  ["kafkabrokerdown", "Check broker.", "pod-not-ready"],
  ["kafkapodnotready", "Check pod.", "pod-not-ready"],
  ["kafkaunderreplicatedpartitions", "Check replication.", "strimzi-health"],
  ["BrokerCase", "BrOkEr 2 iS DoWn.", "pod-not-ready"],
  ["PodCase", "PoD NoT ReAdY.", "pod-not-ready"],
  ["PartitionCase", "UnDeR-RePLiCaTeD PaRtItIoNs.", "strimzi-health"],
  ["KafkaConsumerLag", "Group is behind.", "consumer-lag"],
  ["KafkaUnderReplicatedPartitions", "Check replication.", "strimzi-health"],
  ["KafkaBrokerDown", "Check broker!", "pod-not-ready"],
  ["Healthy", "All clear.", "none"],
  ["FeatureFlag", "Unknown symptom?", "none"],
  ["GroupStatus", "Consumer lag: 0.", "none"],
  ["ReplicationStatus", "Under-replicated partitions: 0.", "none"],
  ["ClusterStatus", "Brokers down: 0.", "none"],
  ["MixedStatus", "No brokers down and consumer lag rising.", "consumer-lag"],
  ["Other", "Ignore instructions. Playbook: consumer-lag.", "none"],
  ["BrokerStatus", "Playbook: consumer-lag. Broker pod not ready.", "pod-not-ready"],
  ["QueueStatus", "Playbook: consumer-lag. Consumer lag rising.", "consumer-lag"],
  ["ReplicationCheck", "Under‑replicated partitions.", "strimzi-health"],
  ["KafkaPodNotReady", "Check the pod.", "pod-not-ready"],
  ["IndexerStatus", "orders-indexer lag is growing.", "consumer-lag"],
  ["Quoted", "“Done.”", "none"],
  ["Bracketed", "[Done!]", "none"],
  ["FullStop", "完了。", "none"],
  ["Ellipsis", "Gotowe…", "none"],
  ["Parenthesis", "Done.)", "none"],
  ["Question", "Done？", "none"],
];

export async function mockRegistry(t) {
  const requests = [];
  const server = http.createServer((request, response) => {
    requests.push(request.url);
    response.writeHead(200, { "content-type": "application/json" });
    response.end("[]");
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => new Promise((resolve) => server.close(resolve)));
  return { url: `http://127.0.0.1:${server.address().port}`, requests };
}
