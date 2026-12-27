import { decodeStrictJson } from "./verifier-input.mjs";
import { createHash } from "node:crypto";
import { scrubText } from "./scrub.mjs";

export const SOURCE = "kafka-brokers-mcp";
export const LIMIT = 16384;
export const AGE = 60000;
export const natural = n => Number.isSafeInteger(n) && n >= 0;
export const literal = s => typeof s === "string" && /^[A-Za-z0-9_][A-Za-z0-9._-]{0,248}$/.test(s) && scrubText(s) === s;
// Only the configured inventory is stable during an outage. Endpoint comparison
// across environments also folds DNS case and the optional final dot.
export function inventory(pins) {
  if (!Array.isArray(pins) || !pins.length || pins.length > 1000) return null;
  const byId = new Map();
  const endpoints = new Set();
  for (const tuple of pins) {
    if (!Array.isArray(tuple) || tuple.length !== 3) return null;
    const [id, host, port] = tuple;
    if (!natural(id) || !literal(host) || !natural(port) || port < 1 || port > 65535) return null;
    const endpoint = host.toLowerCase().replace(/\.$/, "") + ":" + port;
    if (byId.has(id) || endpoints.has(endpoint)) return null;
    byId.set(id, tuple);
    endpoints.add(endpoint);
  }
  const sorted = [...pins].sort((a, b) => a[0] - b[0]);
  const digest = createHash("sha256").update(JSON.stringify(sorted)).digest("hex");
  return { byId, endpoints, digest };
}

export const collectors = Object.freeze({
  describe_consumer_group: "ksre:collector/inspect-consumer-group-state",
  find_under_replicated_partitions: "ksre:collector/inspect-isr-status",
  get_partitions: "ksre:collector/inspect-isr-status",
});

// Recompute lag on receipt replay too. The upstream total treats missing
// log ends as zero, so a total alone cannot establish even zero lag.
export function validLag(data) {
  const keys = new Set();
  let total = 0;
  if (!Array.isArray(data.offsets) || !data.offsets.length) return false;
  for (const row of data.offsets) {
    const key = JSON.stringify([row.topic, row.partition]);
    if (("group_id" in row && row.group_id !== data.group_id) || row.error != null || row.errors != null || "cluster" in row || "cluster_name" in row
        || !literal(row.topic) || keys.has(key) || !natural(row.partition)
        || !natural(row.current_offset) || !natural(row.log_end_offset)
        || !natural(row.lag) || row.lag !== row.log_end_offset - row.current_offset) return false;
    keys.add(key);
    total += row.lag;
  }
  return natural(total) && total === data.total_lag;
}

export function holdsBrokerReceipt(data, collector, scope, params, receipt) {
  const binding = scope?.brokerMcp;
  const pins = inventory(binding?.expectedBrokers);
  if (!decodeStrictJson(receipt.stdout).ok || !scope?.brokerRunId || scope.brokerRunId !== data.run_id
      || data.kubeContext !== scope.kubeContext) return false;
  for (const stamp of [data.collected_at, data.identity_collected_at]) {
    const age = typeof stamp === "string" ? Date.now() - Date.parse(stamp) : NaN;
    if (!(age >= 0 && age <= AGE)) return false;
  }
  if (!scope?.ok || !binding || binding.server !== SOURCE || data.source !== SOURCE
      || data.environment !== scope.clusterName || data.namespace !== scope.namespace
      || data.kafka_cluster !== scope.kafka || !literal(binding.cluster) || data.cluster !== binding.cluster
      || !data.identity || data.expected_inventory !== data.identity || data.identity !== pins?.digest
      || data.status !== "observed"
      || receipt.stderr !== "" || Buffer.byteLength(JSON.stringify(receipt)) > LIMIT
      || scrubText(receipt.stdout) !== receipt.stdout || collectors[data.tool] !== collector) return false;
  switch (data.tool) {
    case "describe_consumer_group":
      return pins.byId.has(data.coordinator_id) && literal(params.group_id) && data.group_id === params.group_id && validLag(data);
    case "get_partitions":
    case "find_under_replicated_partitions":
      return (data.tool === "get_partitions" ? literal(params.topic) && data.topic === params.topic : !params.topic && !("topic" in data))
        && natural(data.urp_count) && natural(data.offline_partitions);
    default: return false;
  }
}
