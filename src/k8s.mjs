import { execFile } from "node:child_process";
import { promisify } from "node:util";

import { collectorId } from "./checks.mjs";
import { callWithClassifiedRetry, classifyThrown, inspectCollectorList } from "./failure-classifier.mjs";
import { scrubText } from "./scrub.mjs";

const execFileAsync = promisify(execFile);

// Free text from the cluster is scrubbed here, once, before it is cut, so a
// credential split by the cut cannot survive as a prefix.
const MESSAGE_MAX = 240;

function clipMessage(value) {
  return scrubText(value).slice(0, MESSAGE_MAX);
}

// A killed kubectl leaves "Command failed:" and the argv, and no reason.
// The signal is the reason. Node sets killed on its own timeout and leaves
// killed false when something else sends the signal, so either one counts.
// A message that already says why, or a withheld kubectl error, stays.
function readErrorText(error) {
  const signal = typeof error?.signal === "string" ? error.signal.trim() : "";
  const killed = error?.killed === true || Boolean(signal);
  const message = String(error?.message ?? "");
  const stderr = typeof error?.stderr === "string" ? error.stderr.trim() : "";
  const trimmed = message.trim();
  // A blank message has no reason of its own. Stderr is that reason, including
  // when the process was also killed.
  if (trimmed === "") {
    if (stderr) return scrubText(stderr);
    if (killed) return signal ? `the read was killed by ${signal}` : "the read was killed";
    return scrubText(message || error);
  }
  // Only a single-line command echo is the argv with nothing else. A multiline
  // message already contains the reason and is not replaced.
  const echo = !trimmed.includes("\n") && /^Command failed:\s+\S/.test(trimmed) && stderr === "";
  if (killed && echo) return signal ? `the read was killed by ${signal}` : "the read was killed";
  return scrubText(message || error);
}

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
    const message = ready?.message ? `: ${clipMessage(ready.message)}` : "";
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
    const message = ready?.message ? `: ${clipMessage(ready.message)}` : "";
    return `KafkaConnect ${name} replicas ${haveReplicas}/${wantReplicas}, ${readyText}${message}`;
  });
}

// Kafka Connect's own task status carries a "trace" field on a FAILED task:
// the worker's exception, with its whole cause chain and stack frames.
//
// The first line is nearly always a generic wrapper ("Exiting WorkerSinkTask
// due to unrecoverable exception."), identical for every failure. The cause
// worth reading is the deepest "Caused by:" line, so prefer that and fall back
// to the first line only when the trace has no cause chain. Either way it is
// one line, capped like any other free-text field this harness summarizes.
//
// A trace is worker-generated free text, not a credential field by name, so
// redact()'s field-name check does not cover what it says. A connector's own
// error message could in principle echo something it was misconfigured with.
// Treat an elaborated trace with that in mind.
const TRACE_LINE_MAX = 240;

function clip(text) {
  return text.length > TRACE_LINE_MAX ? `${text.slice(0, TRACE_LINE_MAX)}…` : text;
}

export function rootCauseOf(trace) {
  // Scrubbed whole (a PEM block spans lines) and before any cut, so no value is left half-cut.
  const lines = typeof trace === "string" ? scrubText(trace).split("\n").map((line) => line.trim()).filter(Boolean) : [];
  if (lines.length === 0) return "";
  const causes = lines.filter((line) => line.startsWith("Caused by:"));
  if (causes.length > 0) return clip(causes[causes.length - 1].replace(/^Caused by:\s*/, ""));
  const first = lines[0];
  return lines.length > 1 && first.length <= TRACE_LINE_MAX ? `${first}…` : clip(first);
}

// "task-0, task-1 FAILED: <cause>": tasks that fail the same way share one
// entry. A task with no trace stays on its own, as "task-2 FAILED".
function describeFailedTasks(tasks) {
  const entries = [];
  const byCause = new Map();
  for (const task of tasks) {
    const id = `task-${task.id ?? "?"}`;
    const cause = rootCauseOf(task.trace);
    if (!cause) {
      entries.push({ ids: [id], state: task.state, cause: "" });
      continue;
    }
    const key = `${task.state}|${cause}`;
    if (byCause.has(key)) {
      byCause.get(key).ids.push(id);
    } else {
      const entry = { ids: [id], state: task.state, cause };
      byCause.set(key, entry);
      entries.push(entry);
    }
  }
  return entries.map((entry) => `${entry.ids.join(", ")} ${entry.state}${entry.cause ? `: ${entry.cause}` : ""}`);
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
        : `tasks not ready: ${describeFailedTasks(failed).join("; ")}`;
    // Connector names are only unique within a Connect cluster, and clusters
    // that run parallel pipelines reuse them (on prod, 298 of 664 names exist
    // in more than one). Say which Connect cluster this one belongs to, or two
    // different connectors read as the same line.
    const connect = item.metadata?.labels?.["strimzi.io/cluster"];
    const where = connect ? ` (${connect})` : "";
    return `KafkaConnector ${name}${where} ${readyText}, connector state ${connectorState}, ${taskText}`;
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
    const message = clipMessage(event.message ?? "");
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

async function kubectlJson(cluster, args, execImpl, namespace, options = {}) {
  // The resource kind, so a failure names the fixture that pins its shape.
  const collector = options.collector || "k8s";
  const outcome = await callWithClassifiedRetry(async () => {
    let stdout = "";
    try {
      ({ stdout } = await execImpl("kubectl", kubeArgs(cluster, args, namespace), {
        timeout: 20_000,
        maxBuffer: 16 * 1024 * 1024,
        encoding: "utf8",
      }));
    } catch (error) {
      const failure = classifyThrown(error);
      const err = new Error(String(error?.message ?? error));
      err.failure = { ...failure, collector };
      err.code = error?.code;
      err.stderr = error?.stderr;
      err.killed = error?.killed;
      err.signal = error?.signal;
      throw err;
    }
    try {
      return JSON.parse(stdout);
    } catch (error) {
      const err = new Error(String(error?.message ?? error));
      err.contract = "unparseable-json";
      err.collector = collector;
      err.failure = classifyThrown(err);
      throw err;
    }
  }, { retryCap: options.retryCap, delay: options.delay });
  if (!outcome.ok) throw outcome.error;
  return outcome.value;
}

// `only` is a set of parts (kafka, pods, events, connect) for a check that reads
// less than everything; without it every part is read, as before.
export async function collectCluster(cluster, execImpl = execFileAsync, only = null, options = {}) {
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
  const partOf = ["kafka", "pods", "events"];
  const resourceKinds = ["kafka", "pod", "event"];

  // One KafkaConnect and one KafkaConnector get per configured Connect cluster.
  // Each entry carries its own namespace, which may differ from the Kafka
  // cluster's. Unconfigured environments (the default) make no extra calls.
  for (const connect of cluster.kafkaConnect ?? []) {
    const ns = connect.namespace ?? cluster.namespace;
    calls.push(["get", "kafkaconnect", "-o", "json"]);
    summarizers.push(summarizeKafkaConnect);
    scopeNames.push(connect.name);
    namespaces.push(ns);
    partOf.push("connect");
    resourceKinds.push("kafkaconnect");
    calls.push(["get", "kafkaconnector", "-l", `strimzi.io/cluster=${connect.name}`, "-o", "json"]);
    summarizers.push(summarizeKafkaConnector);
    scopeNames.push("");
    namespaces.push(ns);
    partOf.push("connect");
    resourceKinds.push("kafkaconnector");
  }

  const wanted = calls.map((_, index) => index).filter((index) => !only || only.has(partOf[index]));
  if (wanted.length === 0) {
    // A check that reads only Connect, on an environment that has none configured.
    // The check asked for that collector and got nothing usable back.
    return { source: "unread", lines: [], errors: [`${cluster.name} has no Connect cluster configured, so there is nothing for this check to read.`], failures: [], reads: { succeeded: 0, failed: 0 }, coverage: { requested: 1, usable: 0 } };
  }

  const facts = [];
  const errors = [];
  const failures = [];
  const succeeded = new Set();
  const failed = new Set();
  const reads = { succeeded: 0, failed: 0 };
  // Usable coverage is the same validation as a successful read: a complete
  // list whose status fields are present. An empty named Kafka, or a payload
  // that is not a list, is not coverage. A list we can summarize that still
  // failed that validation is partial, and its lines stay: a missing status
  // field, or a page with metadata.continue.
  let usable = 0;
  let sawData = false;

  for (const i of wanted) {
    const part = partOf[i];
    const kind = resourceKinds[i];
    let json;
    try {
      json = await kubectlJson(cluster, calls[i], execImpl, namespaces[i], { ...options, collector: kind });
    } catch (error) {
      failed.add(part);
      reads.failed += 1;
      const failure = error?.failure ?? classifyThrown(error);
      failures.push({ ...failure, collector: failure.collector || kind, environment: cluster.name || "", inputs: { context: cluster.kubeContext, namespace: namespaces[i], args: calls[i] } });
      const code = error?.code;
      errors.push(code === "ENOENT"
        ? "kubectl is not on PATH."
        : `kubectl ${calls[i].join(" ")} failed: ${readErrorText(error)} [${failure.class}]`);
      if (code === "ENOENT") break;
      continue;
    }
    // Chat intake withholds what may be a credential, also in a name. So its hook comes
    // after the names were compared, and before anything is said about the list.
    const scoped = options.cleanList
      ? redact(options.cleanList(scopeToKafka(json, scopeNames[i])))
      : scopeToKafka(redact(json), scopeNames[i]);
    // continue is read on the raw list. redact() drops secret-shaped keys, not metadata.continue.
    if (json?.metadata?.continue && scoped && typeof scoped === "object") {
      scoped.metadata = { ...(scoped.metadata ?? {}), continue: json.metadata.continue };
    }
    const violations = inspectCollectorList(scoped, { kind, name: scopeNames[i] || "", collector: kind });
    const blocksSummary = violations.some((item) => item.check === "named-resource-empty" || item.check === "list-shape");
    const truncated = violations.some((item) => item.check === "pagination-continue");
    if (!blocksSummary) {
      sawData = true;
      facts.push(...summarizers[i](scoped));
    }
    // Complete coverage uses the same validation as a successful read.
    // A list we could summarize that still failed validation is partial:
    // a missing status field, or a truncated page. The lines already
    // collected stay. A shape we could not summarize is not coverage.
    if (violations.length === 0) {
      usable += 1;
      reads.succeeded += 1;
      succeeded.add(part);
      continue;
    }
    if (!blocksSummary || truncated) reads.partial = (reads.partial ?? 0) + 1;
    failed.add(part);
    for (const violation of violations) {
      errors.push(violation.message);
      failures.push({
        ...violation,
        inputs: { context: cluster.kubeContext, namespace: namespaces[i], name: scopeNames[i] || "", args: calls[i] },
        environment: cluster.name || "",
      });
    }
  }

  // A part is listed only when every call for it answered. One success does not
  // cover a later failure of the same part, and it does not cover a different part.
  const ids = [];
  for (const part of partOf) {
    if (succeeded.has(part) && !failed.has(part) && !ids.includes(collectorId(part))) ids.push(collectorId(part));
  }

  return {
    source: sawData ? "live" : "unread",
    lines: facts,
    errors,
    failures,
    succeeded: ids,
    reads,
    coverage: { requested: wanted.length, usable },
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
