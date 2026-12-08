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

// A KafkaTopic that the pinned service passes on the gitops-commit gate.
export function topic(partitions = 3, { name = "events", note = "" } = {}) {
  const annotation = note ? `  annotations:\n    demo.example/note: ${note}\n` : "";
  return `apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata:
  name: ${name}
  namespace: kafka
${annotation}  labels:
    strimzi.io/cluster: demo
spec:
  topicName: ${name}
  partitions: ${partitions}
  replicas: 3
  config:
    retention.ms: "86400000"
`;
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

export function runCli(args, { env = {}, input = "", timeoutMs = 60000 } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ["src/cli.mjs", ...withPrivateMemory(args)], {
      cwd: repoRoot,
      env: { PATH: process.env.PATH, ...env },
      stdio: ["pipe", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`propose timed out\n${stderr}`));
    }, timeoutMs);
    child.on("error", (error) => { clearTimeout(timer); reject(error); });
    child.on("close", (code) => { clearTimeout(timer); resolve({ code, stdout, stderr }); });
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

// The text the harness wrote, with the operator's own manifest and diff taken out.
export function withoutPatch(stdout) {
  return stdout.replace(/\nManifest \([^\n]*\):\n[\s\S]*?\nDiff:\n[\s\S]*?\n\n(?=The change goes through)/, "\n");
}

export const COMMAND_LINE = /(?:^|[^A-Za-z0-9-])(?:kubectl|oc|helm|kafka-[a-z0-9-]*)(?![A-Za-z0-9-])/i;
