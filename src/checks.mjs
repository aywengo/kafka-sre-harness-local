// The checks a loop can run. A check is a fixed, read-only selection of what the
// harness already knows how to read, never a command: the schedule names one of
// these, and nothing a schedule says reaches an argv. A new kind of check is
// code (a new reader and a place here), not configuration.
//
//   health      everything: Kafka, pods, events, Connect, broker disks, the registry
//   connectors  KafkaConnect and KafkaConnector resources only
//   pods        the Strimzi pods and the Warning events
//   disk        free space on the brokers' volumes, and its forecast
//   registry    the Schema Registry probe
//
// What is not here is deliberate: consumer lag and topic sizes need a Kafka
// client (kafka-consumer-groups), which this harness does not run.
export const CHECKS = {
  health: { label: "health", parts: ["kafka", "pods", "events", "connect", "disk", "registry"] },
  connectors: { label: "connectors", parts: ["connect"] },
  pods: { label: "pods", parts: ["pods", "events"] },
  disk: { label: "disk", parts: ["disk"] },
  registry: { label: "registry", parts: ["registry"] },
};

export const CHECK_NAMES = Object.keys(CHECKS);

// The parts of a named check. An unknown name throws, naming the ones there are.
export function checkParts(name) {
  if (typeof name !== "string" || !Object.hasOwn(CHECKS, name)) {
    throw new Error(`Unknown check "${String(name)}". Known checks: ${CHECK_NAMES.join(", ")}.`);
  }
  return new Set(CHECKS[name].parts);
}

// Parts that are read through kubectl; disk and registry are read from elsewhere.
export const KUBECTL_PARTS = ["kafka", "pods", "events", "connect"];

// The fixed id of a read-only part, as the audit log names it.
export function collectorId(part) {
  return `harness:collector/${part}`;
}
