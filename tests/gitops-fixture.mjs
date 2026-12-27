// Shared set-up for the proposal tests. A helper, not a test. Every directory
// is made under the system temp folder, and nothing is written in the repository.

import { spawn } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { mkdir, mkdtemp, readFile, readdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { proposeArgs } from "../src/gitops.mjs";

export const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
// The clock of the library tests, and the date its evidence carries. The CLI reads the real clock,
// so a run through it uses today's date.
export const NOW = new Date("2026-12-06T08:00:00Z");
export const FRESH = "2026-12-05";
export const TODAY = new Date().toISOString().slice(0, 10);
export const PATH_IN_REPO = "clusters/demo/events.yaml";

const made = [];
process.on("exit", () => {
  for (const dir of made) rmSync(dir, { recursive: true, force: true });
});

export async function temp(label) {
  const dir = await mkdtemp(path.join(tmpdir(), `kafka-sre-gitops-${label}-`));
  made.push(dir);
  return dir;
}

export function keep(dir) {
  made.push(dir);
  return dir;
}

export function environments(verifiedAt = FRESH) {
  return [
    { name: "demo", trust: "ask", kubeContext: "demo-ctx", namespace: "kafka", ownership: { verifiedAt, gitopsManaged: true, gitopsController: "argocd" } },
    { name: "plain", trust: "ask", kubeContext: "plain-ctx", namespace: "kafka", ownership: { verifiedAt, gitopsManaged: false } },
    { name: "old", trust: "ask", kubeContext: "old-ctx", namespace: "kafka", ownership: { verifiedAt: "2026-01-01", gitopsManaged: true } },
    { name: "unrecorded", trust: "ask", kubeContext: "unrecorded-ctx", namespace: "kafka" },
  ];
}

// A KafkaTopic that the pinned service passes on the gitops-commit gate. topicName and retention change
// only what they name: with neither given the text is the same as before them. topicName null leaves
// spec.topicName out, and retention null leaves retention.ms out; retentionBytes and compression add retention.bytes and compression.type; extraConfig is
// config text written as is. With no config entry at all there is no config key.
export function topic(partitions = 3, {
  name = "events", note = "", topicName = name, retention = "86400000", namespace = "kafka", retentionBytes = "", compression = "", extraConfig = "",
} = {}) {
  const annotation = note ? `  annotations:\n    demo.example/note: ${note}\n` : "";
  const entries = [
    retention === null ? "" : `    retention.ms: "${retention}"\n`,
    retentionBytes ? `    retention.bytes: "${retentionBytes}"\n` : "",
    compression ? `    compression.type: ${compression}\n` : "",
    extraConfig,
  ].join("");
  return `apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata:
  name: ${name}
  namespace: ${namespace}
${annotation}  labels:
    strimzi.io/cluster: demo
spec:
${topicName === null ? "" : `  topicName: ${topicName}\n`}  partitions: ${partitions}
  replicas: 3
${entries ? `  config:\n${entries}` : ""}`;
}

// Storage blocks at the indent of a KafkaNodePool spec (2) or a Kafka spec.kafka (4).
export function persistentStorage(size, { indent = 2, storageClass = "" } = {}) {
  const pad = " ".repeat(indent);
  return `${pad}storage:\n${pad}  type: persistent-claim\n${pad}  size: ${size}\n${storageClass ? `${pad}  class: ${storageClass}\n` : ""}${pad}  deleteClaim: false\n`;
}

export function ephemeralStorage(sizeLimit = "", { indent = 2 } = {}) {
  const pad = " ".repeat(indent);
  return `${pad}storage:\n${pad}  type: ephemeral\n${sizeLimit ? `${pad}  sizeLimit: ${sizeLimit}\n` : ""}`;
}

// volumes: [[id, size], ...]
export function jbodStorage(volumes, { indent = 2 } = {}) {
  const pad = " ".repeat(indent);
  const items = volumes.map(([id, size]) => `${pad}    - id: ${id}\n${pad}      type: persistent-claim\n${pad}      size: ${size}\n${pad}      deleteClaim: false\n`).join("");
  return `${pad}storage:\n${pad}  type: jbod\n${pad}  volumes:\n${items}`;
}

// A KafkaNodePool. roles is a list of words, or a string written as is after "roles:", or null for none.
// annotations: [[key, value], ...].
export function nodePool({ name = "brokers", replicas = "3", roles = ["broker"], storage = persistentStorage("100Gi"), cpu = "2", memory = "8Gi", annotations = [] } = {}) {
  const annotationLines = annotations.length ? `  annotations:\n${annotations.map(([key, value]) => `    ${key}: "${value}"\n`).join("")}` : "";
  let roleLines = "";
  if (Array.isArray(roles)) roleLines = `  roles:\n${roles.map((role) => `    - ${role}\n`).join("")}`;
  else if (typeof roles === "string") roleLines = `  roles: ${roles}\n`;
  const replicaLine = replicas === null ? "" : `  replicas: ${replicas}\n`;
  return `apiVersion: kafka.strimzi.io/v1
kind: KafkaNodePool
metadata:
  name: ${name}
  namespace: kafka
${annotationLines}  labels:
    strimzi.io/cluster: demo
spec:
${replicaLine}${roleLines}${storage}  resources:
    requests:
      cpu: "${cpu}"
      memory: ${memory}
    limits:
      cpu: "${cpu}"
      memory: ${memory}
`;
}

// A Kafka cluster. tls is the tls value of its second listener. storage and zookeeper are text blocks.
// retention null leaves log.retention.ms out; ioThreads adds num.io.threads; extraConfig is config text
// written as is. With no config entry at all there is no config key.
export function kafka({
  replicas = "3", tls = "true", storage = persistentStorage("100Gi", { indent: 4 }), zookeeper = "", clusterCa = "", retention = "604800000", authorization = false,
  ioThreads = "", extraConfig = "",
} = {}) {
  const replicaLine = replicas === null ? "" : `    replicas: ${replicas}\n`;
  const authorizationLines = authorization ? "    authorization:\n      type: simple\n      superUsers:\n        - CN=admin\n" : "";
  const entries = [
    retention === null ? "" : `      log.retention.ms: ${retention}\n`,
    ioThreads ? `      num.io.threads: ${ioThreads}\n` : "",
    extraConfig,
  ].join("");
  return `apiVersion: kafka.strimzi.io/v1
kind: Kafka
metadata:
  name: demo
  namespace: kafka
spec:
  kafka:
    version: 4.1.0
${replicaLine}    listeners:
      - name: plain
        port: 9092
        type: internal
        tls: false
      - name: tls
        port: 9093
        type: internal
        tls: ${tls}
${authorizationLines}${storage}${entries ? `    config:\n${entries}` : ""}${zookeeper}${clusterCa}  entityOperator:
    topicOperator: {}
`;
}

// A stateless KafkaConnect.
export function connect({ replicas = "1", groupId = "connect-cluster" } = {}) {
  return `apiVersion: kafka.strimzi.io/v1
kind: KafkaConnect
metadata:
  name: connect
  namespace: kafka
spec:
  replicas: ${replicas}
  bootstrapServers: demo-kafka-bootstrap:9092
  config:
    group.id: ${groupId}
`;
}

// A KafkaUser with one ACL on a topic, and a producer quota when one is given.
export function kafkaUser({ operation = "Read", producerRate = "" } = {}) {
  const quotas = producerRate ? `  quotas:\n    producerByteRate: ${producerRate}\n` : "";
  return `apiVersion: kafka.strimzi.io/v1
kind: KafkaUser
metadata:
  name: app
  namespace: kafka
  labels:
    strimzi.io/cluster: demo
spec:
  authentication:
    type: tls
  authorization:
    type: simple
    acls:
      - resource:
          type: topic
          name: events
        operations:
          - ${operation}
${quotas}`;
}

export function application(extra = "") {
  return `apiVersion: argoproj.io/v1alpha1
kind: Application
metadata:
  name: demo-kafka
  namespace: argocd
spec:
  project: default
  source:
    repoURL: https://git.example.com/demo/gitops.git
    targetRevision: main
    path: kafka
  destination:
    server: https://kubernetes.default.svc
    namespace: kafka
${extra}`;
}

export const STATEFULSET = `apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: demo-kafka
  namespace: kafka
spec:
  replicas: 3
  serviceName: demo-kafka
  selector:
    matchLabels:
      app: demo
  template:
    metadata:
      labels:
        app: demo
    spec:
      containers:
        - name: kafka
          image: example/kafka:1
`;

// A workspace: the environments file (with an optional judge file beside it), the proposed and base
// files, and the folders a run may write to. config("verifiedAt") sets the evidence date.
export async function workspace(label, { proposed = topic(6), base = topic(3), verifiedAt = FRESH, judge } = {}) {
  const dir = await temp(label);
  const configDir = path.join(dir, "config");
  await mkdir(configDir, { recursive: true });
  await writeFile(path.join(configDir, "clusters.json"), JSON.stringify({ environments: environments(verifiedAt) }));
  if (judge !== undefined) await writeFile(path.join(configDir, "verifier.json"), typeof judge === "string" ? judge : JSON.stringify({ riskJudge: judge }));
  const files = {
    config: path.join(configDir, "clusters.json"),
    proposed: path.join(dir, "proposed.yaml"),
    base: path.join(dir, "base.yaml"),
    outbox: path.join(dir, "outbox"),
    audit: path.join(dir, "audit"),
  };
  if (proposed !== null) await writeFile(files.proposed, proposed);
  if (base !== null) await writeFile(files.base, base);
  return {
    dir,
    ...files,
    // The flags of a run, as the CLI parses them, with the defaults of this workspace.
    flags(extra = {}) {
      // --root is the workspace, so a run through the CLI reads this workspace's judge file (or none) and never the developer's own.
      const flags = { cluster: "demo", file: files.proposed, config: files.config, outbox: files.outbox, audit: files.audit, path: PATH_IN_REPO, root: dir, ...extra };
      if (base !== null && extra.repo === undefined && extra.base === undefined) flags.base = files.base;
      for (const key of Object.keys(flags)) if (flags[key] === null) delete flags[key];
      return flags;
    },
    args(extra = {}) {
      return proposeArgs(this.flags(extra));
    },
  };
}

// Every line of every file in an audit folder, parsed.
export async function auditRecords(dir) {
  let names;
  try {
    names = await readdir(dir);
  } catch {
    return [];
  }
  const records = [];
  for (const name of names.sort()) {
    const text = await readFile(path.join(dir, name), "utf8");
    for (const line of text.split("\n").filter(Boolean)) records.push(JSON.parse(line));
  }
  return records;
}

export async function treeText(dir) {
  let out = "";
  let entries;
  try {
    entries = await readdir(dir, { withFileTypes: true });
  } catch {
    return out;
  }
  for (const entry of entries) {
    const full = path.join(dir, entry.name);
    out += entry.isDirectory() ? await treeText(full) : `${entry.name}\n${await readFile(full, "utf8")}\n`;
  }
  return out;
}

// The CLI as a subprocess with no terminal: both ends are pipes. The environment is minimal, so nothing of
// the machine's own verifier, audit or model settings reaches it.
// A propose run records an action. Keep that row out of the checkout's memory/.
function withPrivateMemory(args) {
  if (args.includes("--memory")) return args;
  const dir = keep(mkdtempSync(path.join(tmpdir(), "kafka-sre-gitops-mem-")));
  const extra = ["--memory", dir, "--lock", path.join(dir, "loop.lock")];
  const split = args.indexOf("--");
  if (split === -1) return [...args, ...extra];
  return [...args.slice(0, split), ...extra, ...args.slice(split)];
}

// Runs fn(item, index) over items with at most `concurrency` active calls.
// On the first error (including falsy thrown values), every worker stops taking
// new items immediately, all in-flight calls drain to settlement, and the first
// error is rethrown so outer fixture teardown always runs last.
export async function runBounded(items, concurrency, fn) {
  if (items.length === 0) return [];
  const results = new Array(items.length);
  const limit = Math.max(1, Math.min(concurrency, items.length));
  let next = 0;
  let hasError = false;
  let firstError;
  const worker = async () => {
    while (!hasError && next < items.length) {
      const index = next;
      next += 1;
      try {
        results[index] = await fn(items[index], index);
      } catch (error) {
        if (!hasError) {
          hasError = true;
          firstError = error;
        }
        return;
      }
    }
  };
  await Promise.allSettled(Array.from({ length: limit }, worker));
  if (hasError) throw firstError;
  return results;
}

export function runCli(args, { env = {}, input = "", timeoutMs = 60000 } = {}) {
  return new Promise((resolve, reject) => {
    const childEnv = {
      PATH: process.env.PATH,
      ...(process.env.TMPDIR ? { TMPDIR: process.env.TMPDIR } : {}),
      GIT_CONFIG_NOSYSTEM: "1",
      GIT_TERMINAL_PROMPT: "0",
      ...env,
    };
    const child = spawn(process.execPath, ["src/cli.mjs", ...withPrivateMemory(args)], {
      cwd: repoRoot,
      env: childEnv,
      stdio: ["pipe", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    let settled = false;
    let timedOut = false;
    let killGuard = null;
    const finish = (fn, value) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (killGuard) clearTimeout(killGuard);
      fn(value);
    };
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    const timer = setTimeout(() => {
      if (settled || timedOut) return;
      timedOut = true;
      child.kill("SIGKILL");
      killGuard = setTimeout(() => finish(reject, new Error(`propose timed out after ${timeoutMs}ms\n${stderr}`)), 2000);
      killGuard.unref?.();
    }, timeoutMs);
    child.on("error", (error) => {
      finish(reject, error);
    });
    child.on("close", (code, signal) => {
      if (timedOut) {
        finish(reject, new Error(`propose timed out after ${timeoutMs}ms\n${stderr}`));
        return;
      }
      finish(resolve, { code, signal, stdout, stderr });
    });
    child.stdin.on("error", () => undefined);
    child.stdin.end(input);
  });
}

// The flags of a workspace as argv words for the CLI.
export function argvOf(flags) {
  const words = [];
  for (const [name, value] of Object.entries(flags)) {
    words.push(`--${name}`);
    if (value !== true) words.push(String(value));
  }
  return words;
}

// A fetch that answers with a fixed body, for the tests that hand-build an envelope.
export function replying(body, status = 200) {
  return async () => ({ status, text: async () => (typeof body === "string" ? body : JSON.stringify(body)) });
}

// A wrapper that counts the calls of a fetch and passes them on.
export function counting(inner = globalThis.fetch) {
  const calls = [];
  const fetchImpl = async (url, init) => {
    calls.push({ url: String(url), body: init?.body ? JSON.parse(init.body) : null });
    return inner(url, init);
  };
  return { calls, fetchImpl };
}

// The text the harness wrote, with the operator's own manifest and diff taken out, and the rollback
// manifest and diff (the operator's current file) with them.
export function withoutPatch(stdout) {
  return stdout
    .replace(/\nRollback manifest \([^\n]*\):\n[\s\S]*?\nRollback diff:\n[\s\S]*?\n\n(?=Post-check \(not yet observed\): |The change goes through)/, "\n")
    .replace(/\nManifest \([^\n]*\):\n[\s\S]*?\nDiff:\n[\s\S]*?\n\n(?=Rollback(?::| warning| quarantined)|Post-check \(not yet observed\): |The change goes through)/, "\n");
}

// The one command the harness itself names: the read-only post-sync diagnose of a verified proposal.
export const POST_CHECK_LINE = /^Post-check \(not yet observed\): kafka-sre diagnose --cluster [A-Za-z0-9._-]+ --symptom ksre:symptom\/[a-z0-9-]+(?: --topic [A-Za-z0-9._-]+)?$/;
export const POST_CHECK_COMMAND = /^kafka-sre diagnose --cluster [A-Za-z0-9._-]+ --symptom ksre:symptom\/[a-z0-9-]+(?: --topic [A-Za-z0-9._-]+)?$/;

// The text with the Post-check lines taken out, and nothing else: one block of one to three adjacent lines,
// one per symptom, each exactly the harness's own diagnose command. A line that is not, a fourth line, or a
// second block stays in and fails the command scan.
export function withoutPostCheck(stdout) {
  const lines = stdout.split("\n");
  const at = lines.findIndex((line) => line.startsWith("Post-check (not yet observed): "));
  if (at === -1) return stdout;
  let end = at;
  while (end < lines.length && end - at < 3 && lines[end].startsWith("Post-check (not yet observed): ") && POST_CHECK_LINE.test(lines[end])) end += 1;
  if (end === at) return stdout;
  return [...lines.slice(0, at), ...lines.slice(end)].join("\n");
}

// The line that says the checks do not cover the whole change: fixed words and reason words only.
const COVERAGE_WORD = "(?:multi-symptom|multi-namespace|namespace-mismatch|unparsed-base)";
export const COVERAGE_LINE = new RegExp(`^Post-check coverage: partial \\(${COVERAGE_WORD}(?:, ${COVERAGE_WORD})*\\)\\. The checks above do not cover the whole change\\.$`);

// The Post-check lines of a preview, in order.
export function postCheckLinesOf(stdout) {
  return stdout.split("\n").filter((line) => line.startsWith("Post-check (not yet observed): "));
}

export const COMMAND_LINE = /(?:^|[^A-Za-z0-9-])(?:kubectl|oc|helm|kafka-[a-z0-9-]*)(?![A-Za-z0-9-])/i;
