// Before a kubectl, oc, helm, or Kafka command runs, ask the verifier.
// The write gate still decides allow, ask, deny, redirect, and block. A pass
// from the verifier does not change that. Anything short of a tool-execution
// pass becomes block, including a verifier that cannot be reached.

import { readFile, stat } from "node:fs/promises";
import { gatedCommands, locatedVerb } from "./policy.mjs";
import { enforceShell } from "./environments.mjs";
import {
  callVerifier,
  credentialEnvelope,
  failClosed,
  formatVerifierReason,
  holdsCredential,
  localRefusal,
  permitsExecution,
  verdictOf,
} from "./verifier.mjs";

const MAX_MANIFEST_BYTES = 262144;
const MAX_FILES = 16;

function baseName(token) {
  const parts = String(token).split(/[/\\]/);
  return parts[parts.length - 1];
}

function family(argv) {
  const name = baseName(argv[0] ?? "").toLowerCase().replace(/\.exe$/, "");
  if (name === "kubectl" || name === "oc") return "kube";
  if (name === "helm") return "helm";
  return "";
}

function verbOf(argv) {
  return locatedVerb(argv);
}

function isKafka(argv) {
  const name = baseName(argv[0] ?? "").toLowerCase().replace(/\.(?:exe|sh|bat)$/, "");
  return name.startsWith("kafka-") && !name.startsWith("kafka-sre");
}

// -f on kubectl logs follows the stream. Everywhere else it names a file.
function manifestPaths(argv) {
  const kind = family(argv);
  if (kind !== "kube" && kind !== "helm") return { files: [], kustomize: false, dryRunServer: false, broken: false };
  const follow = kind === "kube" && verbOf(argv) === "logs";
  const files = [];
  let kustomize = false;
  let dryRunServer = false;
  let broken = false;
  for (let i = 1; i < argv.length; i += 1) {
    const token = argv[i];
    if (token === "--") break;
    if (token === "--dry-run=server" || (token === "--dry-run" && argv[i + 1] === "server")) dryRunServer = true;
    if (token === "-k" || token === "--kustomize" || token.startsWith("--kustomize=")) kustomize = true;
    if (follow && (token === "-f" || token === "--follow")) continue;
    // A short cluster that hides -f (-ffile.yaml, -Rf) is a file the check cannot see.
    // A cluster whose first letter takes a value (-lfoo=bar, -nkafka) is that flag, not a file.
    if (!token.startsWith("--") && /^-[A-Za-z]*f/.test(token) && token !== "-f") {
      const letters = /^-([A-Za-z]+)/.exec(token)?.[1] ?? "";
      if (!letters[0] || !"lnocpsv".includes(letters[0])) broken = true;
    }
    if (token === "-f" || token === "--filename" || token === "--values") {
      const next = argv[i + 1];
      if (!next || next === "--" || next.startsWith("-")) broken = true;
      else files.push(next);
    } else if (token.startsWith("--filename=") || token.startsWith("--values=")) {
      files.push(token.slice(token.indexOf("=") + 1));
    }
  }
  return { files, kustomize, dryRunServer, broken };
}

function setValues(argv) {
  if (family(argv) !== "helm") return { values: null, broken: false };
  const values = {};
  let seen = false;
  let broken = false;
  const take = (raw) => {
    if (!raw) {
      broken = true;
      return;
    }
    seen = true;
    for (const part of raw.split(",")) {
      const eq = part.indexOf("=");
      if (eq <= 0) {
        broken = true;
        continue;
      }
      values[part.slice(0, eq)] = part.slice(eq + 1);
    }
  };
  for (let i = 1; i < argv.length; i += 1) {
    const token = argv[i];
    if (token === "--") break;
    if (token === "--set" || token === "--set-string") take(argv[i + 1]);
    else if (token.startsWith("--set=") || token.startsWith("--set-string=")) take(token.slice(token.indexOf("=") + 1));
  }
  return { values: seen ? values : null, broken };
}

const KAFKA_CONFIG_FLAGS = ["--command-config", "--consumer.config", "--producer.config", "--consumer-config", "--producer-config"];

function flagFiles(argv, names) {
  const files = [];
  let broken = false;
  for (let i = 1; i < argv.length; i += 1) {
    const token = argv[i];
    if (token === "--") break;
    const eq = token.indexOf("=");
    const name = eq === -1 ? token : token.slice(0, eq);
    if (!names.includes(name)) continue;
    const value = eq === -1 ? argv[i + 1] : token.slice(eq + 1);
    if (eq === -1) i += 1;
    if (!value || value === "--" || value.startsWith("-")) broken = true;
    else files.push(value);
  }
  return { files, broken };
}

function kafkaConfigPaths(argv) {
  if (!isKafka(argv)) return { files: [], broken: false };
  return flagFiles(argv, KAFKA_CONFIG_FLAGS);
}

function setFiles(argv) {
  if (family(argv) !== "helm") return { entries: [], broken: false };
  const entries = [];
  let broken = false;
  const take = (raw) => {
    if (!raw) {
      broken = true;
      return;
    }
    for (const part of raw.split(",")) {
      const eq = part.indexOf("=");
      if (eq <= 0 || !part.slice(eq + 1)) broken = true;
      else entries.push(part.slice(eq + 1));
    }
  };
  for (let i = 1; i < argv.length; i += 1) {
    const token = argv[i];
    if (token === "--") break;
    if (token === "--set-file") {
      take(argv[i + 1]);
      i += 1;
    } else if (token.startsWith("--set-file=")) take(token.slice("--set-file=".length));
  }
  return { entries, broken };
}

function parseProperties(text) {
  const config = {};
  for (const raw of text.split("\n")) {
    const line = raw.trim();
    if (!line || line.startsWith("#") || line.startsWith(";")) continue;
    const eq = line.indexOf("=");
    if (eq <= 0) return null;
    config[line.slice(0, eq).trim()] = line.slice(eq + 1).trim();
  }
  return Object.keys(config).length ? config : null;
}

function checked(value) {
  const summary = verdictOf(value);
  return {
    checked: true,
    execute: permitsExecution(value),
    ...summary,
    reason: formatVerifierReason(value),
    envelope: value,
  };
}

const NOT_OURS = {
  checked: false,
  execute: true,
  verdict: null,
  codes: [],
  rules: [],
  claimStatus: null,
  quarantined: false,
  failureMode: null,
  reason: "",
};

async function readTextFile(file, options, tool, rule) {
  const refuse = () => ({ envelope: localRefusal(tool, options.gateContext, rule, "ksre:violation-category/missing-precondition") });
  if (file === "-" || file === "") return refuse();
  const read = options.readFileImpl ?? readFile;
  const statImpl = options.statImpl ?? stat;
  let info;
  try {
    info = await statImpl(file);
  } catch {
    return refuse();
  }
  if (!info.isFile() || info.size > MAX_MANIFEST_BYTES) return refuse();
  let text;
  try {
    text = await read(file, "utf8");
  } catch {
    return refuse();
  }
  if (text.includes("\0")) return refuse();
  if (holdsCredential(text)) return { envelope: credentialEnvelope(tool, options.gateContext) };
  return { text };
}

async function readManifest(file, options) {
  return readTextFile(file, options, "check_manifest", "manifest-unreadable");
}

async function readProperties(file, options) {
  const loaded = await readTextFile(file, options, "check_config", "config-unreadable");
  if (loaded.envelope) return loaded;
  const config = parseProperties(loaded.text);
  if (!config) return { envelope: localRefusal("check_config", options.gateContext, "config-unreadable", "ksre:violation-category/missing-precondition") };
  return { config };
}

export async function verifyGatedCommand(command, options = {}) {
  const gateContext = options.gateContext === "proposal" ? "proposal" : "tool-execution";
  const withGate = { ...options, gateContext };
  let commands = [];
  try {
    commands = gatedCommands(command);
  } catch {
    return checked(failClosed("check_command", gateContext, "malformed"));
  }
  if (commands.length === 0) return { ...NOT_OURS };
  if (holdsCredential(command) || commands.some((argv) => holdsCredential(argv))) {
    return checked(credentialEnvelope("check_command", gateContext));
  }

  let passed = null;
  for (const argv of commands) {
    const files = manifestPaths(argv);
    if (files.dryRunServer) return checked(localRefusal("check_command", gateContext, "server-dry-run", "ksre:violation-category/unsupported-claim"));
    if (files.kustomize || files.broken || files.files.length > MAX_FILES) {
      return checked(localRefusal("check_manifest", gateContext, files.kustomize ? "unrendered-manifest" : "manifest-unreadable", "ksre:violation-category/missing-precondition"));
    }
    const sets = setValues(argv);
    const kafkaFiles = kafkaConfigPaths(argv);
    const helmFiles = setFiles(argv);
    if (sets.broken || kafkaFiles.broken || helmFiles.broken) {
      return checked(localRefusal("check_config", gateContext, "config-unreadable", "ksre:violation-category/missing-precondition"));
    }

    const commandReply = await callVerifier("check_command", { argv, gate_context: gateContext }, withGate);
    if (!commandReply.envelope || commandReply.envelope.result?.verdict !== "pass") return checked(commandReply.envelope);
    for (const file of files.files) {
      const loaded = await readManifest(file, withGate);
      if (loaded.envelope) return checked(loaded.envelope);
      const manifestReply = await callVerifier("check_manifest", { manifest: loaded.text, gate_context: gateContext }, withGate);
      if (manifestReply.envelope.result?.verdict !== "pass") return checked(manifestReply.envelope);
    }
    if (sets.values) {
      const configReply = await callVerifier("check_config", { config: sets.values, gate_context: gateContext }, withGate);
      if (configReply.envelope.result?.verdict !== "pass") return checked(configReply.envelope);
    }
    for (const file of [...kafkaFiles.files, ...helmFiles.entries]) {
      const loaded = await readProperties(file, withGate);
      if (loaded.envelope) return checked(loaded.envelope);
      const configReply = await callVerifier("check_config", { config: loaded.config, gate_context: gateContext }, withGate);
      if (configReply.envelope.result?.verdict !== "pass") return checked(configReply.envelope);
    }
    passed = commandReply.envelope;
  }
  return checked(passed);
}

// The write gate's word is kept when it already refuses the call. allow and
// ask still have to pass the verifier, and a miss there is block.
export async function enforceShellWithVerifier(command, environments, options = {}) {
  const decision = enforceShell(command, environments, options);
  if (decision.action !== "allow" && decision.action !== "ask") return decision;
  const review = await verifyGatedCommand(command, { ...options, gateContext: "tool-execution" });
  if (!review.checked || review.execute) return decision;
  return {
    ...decision,
    allow: false,
    kind: "block",
    action: "block",
    reason: review.reason,
    verifier: review,
  };
}
