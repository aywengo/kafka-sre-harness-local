import { execFile } from "node:child_process";
import { promisify } from "node:util";

const execFileAsync = promisify(execFile);

const SECRET_KEY = /certificate|privatekey|password|token|secret|keystore|truststore/i;

const PEM = /-----BEGIN [A-Z0-9 ]{1,40}-----/;

export function redact(value, depth = 0) {
  if (depth > 32 || value == null) return value;
  if (typeof value === "string") return PEM.test(value) ? "[redacted]" : value;
  if (Array.isArray(value)) return value.map((item) => redact(item, depth + 1));
  if (typeof value !== "object") return value;
  const out = {};
  for (const [key, child] of Object.entries(value)) {
    if (SECRET_KEY.test(key)) continue;
    out[key] = redact(child, depth + 1);
  }
  return out;
}

export function summarizeKafka(list) {
  const items = list?.items ?? [];
  if (items.length === 0) return ["No Kafka resources in this namespace."];
  return items.map((item) => {
    const name = item.metadata?.name ?? "(unnamed)";
    const version = item.status?.kafkaVersion ?? item.spec?.kafka?.version ?? "unknown";
    const conditions = item.status?.conditions ?? [];
    const ready = conditions.find((c) => c.type === "Ready");
    const readyText = ready ? `Ready=${ready.status}${ready.reason ? ` (${ready.reason})` : ""}` : "Ready condition missing";
    const message = ready?.message ? `: ${String(ready.message).slice(0, 240)}` : "";
    return `Kafka ${name} version ${version}, ${readyText}${message}`;
  });
}

export function summarizeKafkaConnect(list) {
  const items = list?.items ?? [];
  if (items.length === 0) return ["No KafkaConnect resources in this namespace."];
  return items.map((item) => {
    const name = item.metadata?.name ?? "(unnamed)";
    const wantReplicas = item.spec?.replicas ?? "unknown";
    const haveReplicas = item.status?.replicas ?? "unknown";
    const conditions = item.status?.conditions ?? [];
    const ready = conditions.find((c) => c.type === "Ready");
    const readyText = ready ? `Ready=${ready.status}${ready.reason ? ` (${ready.reason})` : ""}` : "Ready condition missing";
    const message = ready?.message ? `: ${String(ready.message).slice(0, 240)}` : "";
    return `KafkaConnect ${name} replicas ${haveReplicas}/${wantReplicas}, ${readyText}${message}`;
  });
}

// Kafka Connect's own task status carries a "trace" field on a FAILED task:
// the exception's message and stack trace from the worker. It is often many
// lines; keep only the first, which is normally the exception class and
// message ("org.apache.kafka.connect.errors.ConnectException: ..."), and cap
// it like any other free-text field this harness summarizes. A trace is
// worker-generated free text, not a credential field by name, so it passes
// through redact()'s field-name check same as any other status text -- but
// it is also the least-controlled text this harness surfaces, since a
// connector's own error message could in principle echo a secret it was
// misconfigured with. Treat an elaborated trace with that in mind.
function describeFailedTask(task) {
  const base = `task-${task.id ?? "?"} ${task.state}`;
  const trace = typeof task.trace === "string" ? task.trace.trim() : "";
  if (!trace) return base;
  const firstLine = trace.split("\n")[0].slice(0, 240);
  const more = trace.length > firstLine.length;
  return `${base}: ${firstLine}${more ? "…" : ""}`;
}

export function summarizeKafkaConnector(list) {
  const items = list?.items ?? [];
  if (items.length === 0) return ["No KafkaConnector resources in this namespace."];
  return items.map((item) => {
    const name = item.metadata?.name ?? "(unnamed)";
    const conditions = item.status?.conditions ?? [];
    const ready = conditions.find((c) => c.type === "Ready");
    const readyText = ready ? `Ready=${ready.status}${ready.reason ? ` (${ready.reason})` : ""}` : "Ready condition missing";
    const connectorState = item.status?.connectorStatus?.connector?.state ?? "unknown";
    const tasks = item.status?.connectorStatus?.tasks ?? [];
    const failed = tasks.filter((task) => task.state && task.state !== "RUNNING");
    const taskText = tasks.length === 0
      ? "no tasks reported"
      : failed.length === 0
        ? `tasks ${tasks.length}/${tasks.length} running`
        : `tasks not ready: ${failed.map(describeFailedTask).join("; ")}`;
    return `KafkaConnector ${name} ${readyText}, connector state ${connectorState}, ${taskText}`;
  });
}

export function summarizePods(list) {
  const items = list?.items ?? [];
  if (items.length === 0) return ["No pods matched the Strimzi label."];
  return items.map((pod) => {
    const name = pod.metadata?.name ?? "(unnamed)";
    const phase = pod.status?.phase ?? "Unknown";
    const containers = pod.status?.containerStatuses ?? [];
    const bad = containers.filter((c) => c.ready === false);
    if (bad.length === 0) return `Pod ${name} phase ${phase}, containers ready.`;
    const detail = bad.map((c) => {
      const reason = c.state?.waiting?.reason || c.state?.terminated?.reason || "NotReady";
      return `${c.name} ${reason} restarts ${c.restartCount ?? 0}`;
    }).join("; ");
    return `Pod ${name} phase ${phase}, not ready: ${detail}`;
  });
}

export function summarizeEvents(list) {
  const warnings = (list?.items ?? []).filter((event) => event.type === "Warning");
  if (warnings.length === 0) return ["No Warning events in the collected list."];
  return warnings.slice(-8).map((event) => {
    const who = event.involvedObject?.name ?? "cluster";
    const message = String(event.message ?? "").slice(0, 240);
    return `Warning ${event.reason ?? "Event"} on ${who}: ${message}`;
  });
}

function belongsToKafka(item, kafkaName) {
  const name = item?.metadata?.name ?? item?.involvedObject?.name ?? "";
  return name === kafkaName || name.startsWith(`${kafkaName}-`);
}

function scopeToKafka(list, kafkaName) {
  if (!kafkaName || !list || typeof list !== "object" || !Array.isArray(list.items)) return list;
  return { ...list, items: list.items.filter((item) => belongsToKafka(item, kafkaName)) };
}

function kubeArgs(cluster, rest, namespace) {
  const args = ["--context", cluster.kubeContext];
  const ns = namespace ?? cluster.namespace;
  if (ns) args.push("-n", ns);
  return [...args, ...rest];
}

async function kubectlJson(cluster, args, execImpl, namespace) {
  const { stdout } = await execImpl("kubectl", kubeArgs(cluster, args, namespace), {
    timeout: 20_000,
    maxBuffer: 16 * 1024 * 1024,
    encoding: "utf8",
  });
  return JSON.parse(stdout);
}

export async function collectCluster(cluster, execImpl = execFileAsync) {
  // Fixed kubectl gets. Incident text is never copied onto this argv.
  const podLabel = cluster.kafka ? `strimzi.io/cluster=${cluster.kafka}` : "strimzi.io/kind";
  const calls = [
    ["get", "kafka", "-o", "json"],
    ["get", "pods", "-l", podLabel, "-o", "json"],
    ["get", "events", "--sort-by=.lastTimestamp", "-o", "json"],
  ];
  const summarizers = [summarizeKafka, summarizePods, summarizeEvents];
  const scopeNames = [cluster.kafka, cluster.kafka, cluster.kafka];
  const namespaces = [cluster.namespace, cluster.namespace, cluster.namespace];

  // One KafkaConnect and one KafkaConnector get per configured Connect cluster.
  // Each entry carries its own namespace, which may differ from the Kafka
  // cluster's. Unconfigured environments (the default) make no extra calls.
  for (const connect of cluster.kafkaConnect ?? []) {
    const ns = connect.namespace ?? cluster.namespace;
    calls.push(["get", "kafkaconnect", "-o", "json"]);
    summarizers.push(summarizeKafkaConnect);
    scopeNames.push(connect.name);
    namespaces.push(ns);
    calls.push(["get", "kafkaconnector", "-l", `strimzi.io/cluster=${connect.name}`, "-o", "json"]);
    summarizers.push(summarizeKafkaConnector);
    scopeNames.push("");
    namespaces.push(ns);
  }

  const facts = [];
  const errors = [];
  let sawData = false;

  for (let i = 0; i < calls.length; i += 1) {
    try {
      const json = scopeToKafka(redact(await kubectlJson(cluster, calls[i], execImpl, namespaces[i])), scopeNames[i]);
      sawData = true;
      facts.push(...summarizers[i](json));
    } catch (error) {
      const code = error?.code;
      const missing = code === "ENOENT" || /not found/i.test(error?.message ?? "");
      errors.push(missing && code === "ENOENT"
        ? "kubectl is not on PATH."
        : `kubectl ${calls[i].join(" ")} failed: ${error?.message ?? error}`);
      if (code === "ENOENT") break;
    }
  }

  return {
    source: sawData ? "live" : "unread",
    lines: facts,
    errors,
  };
}

export function collectObserved(observed) {
  const clean = redact(observed ?? {});
  return {
    source: "fixture",
    lines: [
      ...summarizeKafka(clean.kafka),
      ...summarizePods(clean.pods),
      ...summarizeEvents(clean.events),
    ],
    errors: [],
  };
}
