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
const VERDICT_RANK = { pass: 0, repair: 1, escalate: 2, block: 3 };

function stricterVerdict(left, right) {
  return (VERDICT_RANK[left] ?? -1) >= (VERDICT_RANK[right] ?? -1) ? left : right;
}

// check_command may refuse --alter before the inline keys are looked at. The
// config check still runs, and a config miss is folded into that refusal.
function mergeConfigOntoCommand(commandEnvelope, configEnvelope) {
  const cmd = commandEnvelope.result ?? {};
  const cfg = configEnvelope.result ?? {};
  const cmdFindings = commandEnvelope.details?.findings;
  const cfgFindings = configEnvelope.details?.findings;
  const details = { ...(commandEnvelope.details ?? {}) };
  if (Array.isArray(cmdFindings) || Array.isArray(cfgFindings)) {
    details.findings = [
      ...(Array.isArray(cmdFindings) ? cmdFindings : []),
      ...(Array.isArray(cfgFindings) ? cfgFindings : []),
    ];
  }
  return {
    ...commandEnvelope,
    result: {
      ...cmd,
      verdict: stricterVerdict(cmd.verdict, cfg.verdict),
      deterministic_verdict: stricterVerdict(cmd.deterministic_verdict, cfg.deterministic_verdict),
      claim_status: cmd.claim_status === "unverified" || cfg.claim_status === "unverified" ? "unverified" : cmd.claim_status,
      quarantined: Boolean(cmd.quarantined || cfg.quarantined),
      violations: [
        ...(Array.isArray(cmd.violations) ? cmd.violations : []),
        ...(Array.isArray(cfg.violations) ? cfg.violations : []),
      ],
    },
    details,
  };
}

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

function isServerDryRun(token, next) {
  const lower = String(token).toLowerCase();
  if (lower === "--dry-run=server") return true;
  return lower === "--dry-run" && String(next ?? "").toLowerCase() === "server";
}

// -k alone, --kustomize, or the directory glued on (-k./base, -kbase).
function isKustomize(token) {
  const text = String(token);
  const lower = text.toLowerCase();
  if (lower === "-k" || lower === "--kustomize" || lower.startsWith("--kustomize=")) return true;
  return !text.startsWith("--") && text.length > 2 && lower.startsWith("-k");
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
    if (isServerDryRun(token, argv[i + 1])) dryRunServer = true;
    if (isKustomize(token)) kustomize = true;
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
  const entries = [];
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
    else entries.push({ flag: name, path: value });
  }
  return { entries, broken };
}

function kafkaConfigPaths(argv) {
  if (!isKafka(argv)) return { entries: [], broken: false };
  return flagFiles(argv, KAFKA_CONFIG_FLAGS);
}

// The pinned check_command reads flag names only. A config key inside a flag
// value (--add-config retention.mss=1) is checked here, with check_config.
// kafka-configs takes its scope from --entity-type or a shortcut flag. Quotas,
// logger names and the like are not in the config catalogue, so any other
// entity, or one that cannot be told, is not sent and not refused.
const ENTITY_SCOPES = { topics: "topic", brokers: "broker" };
const SHORTCUT_SCOPES = { "--topic": "topic", "--broker": "broker", "--broker-defaults": "broker" };
const OTHER_ENTITY_FLAG = /^--(?:user|client|ip|group|client-metrics|broker-logger)(?:-defaults)?$/;

function inlineFlagValues(argv, names) {
  const values = [];
  for (let i = 1; i < argv.length; i += 1) {
    const token = String(argv[i]);
    if (token === "--") break;
    const eq = token.indexOf("=");
    const name = eq === -1 ? token : token.slice(0, eq);
    if (!names.includes(name)) continue;
    if (eq === -1) {
      values.push(argv[i + 1]);
      i += 1;
    } else {
      values.push(token.slice(eq + 1));
    }
  }
  return values;
}

function configsScope(argv) {
  const found = new Set();
  for (const type of inlineFlagValues(argv, ["--entity-type"])) found.add(ENTITY_SCOPES[String(type)] ?? "other");
  for (let i = 1; i < argv.length; i += 1) {
    const token = String(argv[i]);
    if (token === "--") break;
    const name = token.split("=")[0];
    if (Object.hasOwn(SHORTCUT_SCOPES, name)) found.add(SHORTCUT_SCOPES[name]);
    else if (OTHER_ENTITY_FLAG.test(name)) found.add("other");
  }
  if (found.size !== 1) return "";
  const [scope] = found;
  return scope === "other" ? "" : scope;
}

// Split on commas outside brackets. Null when the brackets do not balance.
function splitPairs(raw) {
  const parts = [];
  let depth = 0;
  let start = 0;
  for (let i = 0; i < raw.length; i += 1) {
    const char = raw[i];
    if (char === "[") depth += 1;
    else if (char === "]") {
      depth -= 1;
      if (depth < 0) return null;
    } else if (char === "," && depth === 0) {
      parts.push(raw.slice(start, i));
      start = i + 1;
    }
  }
  if (depth !== 0) return null;
  parts.push(raw.slice(start));
  return parts;
}

function kafkaInlineConfigs(argv) {
  if (!isKafka(argv)) return { checks: [], broken: false };
  const tool = baseName(argv[0]).toLowerCase().replace(/\.(?:exe|sh|bat)$/, "");
  let flag;
  let scope;
  if (tool === "kafka-configs") {
    flag = "--add-config";
    scope = configsScope(argv);
  } else if (tool === "kafka-topics") {
    flag = "--config";
    scope = "topic";
  } else {
    return { checks: [], broken: false };
  }
  if (!scope) return { checks: [], broken: false };
  const raws = inlineFlagValues(argv, [flag]);
  if (raws.length === 0) return { checks: [], broken: false };
  const config = {};
  for (const raw of raws) {
    // kafka-topics takes one key=value per --config and the value may hold commas.
    // kafka-configs takes a comma separated list, with brackets around a list value.
    const readable = typeof raw === "string" && raw !== "--" && !raw.startsWith("-");
    const parts = !readable ? null : tool === "kafka-topics" ? [raw] : splitPairs(raw);
    if (!parts) return { checks: [], broken: true };
    for (const part of parts) {
      const eq = part.indexOf("=");
      if (eq <= 0) return { checks: [], broken: true };
      let value = part.slice(eq + 1);
      if (value.startsWith("[") && value.endsWith("]")) value = value.slice(1, -1);
      if (!value) return { checks: [], broken: true };
      config[part.slice(0, eq)] = value;
    }
  }
  return { checks: [{ scope, config }], broken: false };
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
      else entries.push({ key: part.slice(0, eq), path: part.slice(eq + 1) });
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

const CONFIG_KEY = /^[A-Za-z][A-Za-z0-9._-]{0,200}$/;

function flatConfigValue(value) {
  if (typeof value === "string") return value.length > 0 && value.length <= 4096 ? value : null;
  if (typeof value === "boolean") return value ? "true" : "false";
  if (typeof value === "number" && Number.isFinite(value)) return String(value);
  return null;
}

// --set-json and --set-literal are values, not files. A value that can be a
// flat config is checked. Anything else fails closed.
function literalValues(argv) {
  if (family(argv) !== "helm") return { values: null, broken: false };
  const values = {};
  let seen = false;
  let broken = false;
  const take = (raw, kind) => {
    seen = true;
    if (!raw) {
      broken = true;
      return;
    }
    const eq = raw.indexOf("=");
    if (eq <= 0) {
      broken = true;
      return;
    }
    const key = raw.slice(0, eq);
    const rest = raw.slice(eq + 1);
    if (kind === "literal") {
      if (!CONFIG_KEY.test(key) || rest.length === 0 || rest.length > 4096) broken = true;
      else values[key] = rest;
      return;
    }
    let parsed;
    try {
      parsed = JSON.parse(rest);
    } catch {
      broken = true;
      return;
    }
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
      const pairs = Object.entries(parsed);
      if (pairs.length === 0) {
        broken = true;
        return;
      }
      for (const [child, value] of pairs) {
        const flat = flatConfigValue(value);
        if (!CONFIG_KEY.test(child) || flat === null) {
          broken = true;
          return;
        }
        values[child] = flat;
      }
      return;
    }
    const flat = flatConfigValue(parsed);
    if (!CONFIG_KEY.test(key) || flat === null) broken = true;
    else values[key] = flat;
  };
  for (let i = 1; i < argv.length; i += 1) {
    const token = argv[i];
    if (token === "--") break;
    if (token === "--set-literal" || token === "--set-json") {
      take(argv[i + 1], token === "--set-json" ? "json" : "literal");
      i += 1;
    } else if (token.startsWith("--set-literal=")) take(token.slice("--set-literal=".length), "literal");
    else if (token.startsWith("--set-json=")) take(token.slice("--set-json=".length), "json");
  }
  return { values: seen ? values : null, broken };
}

// scope is required by the pinned check_config. The name comes from the flag
// or the helm key. A snippet with no such hint is checked as topic, which is
// where min.insync.replicas and replication.factor are compared.
function scopeFor(argv, label = "") {
  const hint = String(label).toLowerCase();
  if (hint.includes("producer")) return "producer";
  if (hint.includes("consumer")) return "consumer";
  if (hint.includes("connect")) return "connect";
  if (hint.includes("broker")) return "broker";
  if (hint.includes("topic")) return "topic";
  if (hint.includes("command-config") || hint.includes("command.config")) return "producer";
  const name = baseName(argv[0] ?? "").toLowerCase().replace(/\.(?:exe|sh|bat)$/, "");
  if (name.includes("console-producer")) return "producer";
  if (name.includes("console-consumer") || name.includes("consumer-group")) return "consumer";
  if (name.includes("connect")) return "connect";
  if (name.startsWith("kafka-topics")) return "topic";
  return "topic";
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

// meta.sent is true when any request in this review was sent. meta.service is
// the identity the service returned, when one was parsed. A local refusal
// before fetch leaves both empty. local is true when the answer was built here
// without a request of its own: a refusal before any request, or one made here
// after an earlier request had passed. An answer built here because a sent
// request failed is not local, and it carries a failureMode instead.
function checked(value, meta = {}) {
  const summary = verdictOf(value);
  return {
    checked: true,
    sent: meta.sent === true,
    service: meta.service ?? null,
    local: meta.local !== false,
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
  let meta = { sent: false, service: null, local: true };
  const remember = (reply) => {
    meta = { ...meta, local: reply?.sent !== true };
    if (reply?.sent === true) meta = { ...meta, sent: true };
    if (reply?.service) meta = { ...meta, service: reply.service };
  };
  for (const argv of commands) {
    const files = manifestPaths(argv);
    if (files.dryRunServer) return checked(localRefusal("check_command", gateContext, "server-dry-run", "ksre:violation-category/unsupported-claim"), { ...meta, local: true });
    if (files.kustomize || files.broken || files.files.length > MAX_FILES) {
      return checked(localRefusal("check_manifest", gateContext, files.kustomize ? "unrendered-manifest" : "manifest-unreadable", "ksre:violation-category/missing-precondition"), { ...meta, local: true });
    }
    const sets = setValues(argv);
    const literals = literalValues(argv);
    const kafkaFiles = kafkaConfigPaths(argv);
    const helmFiles = setFiles(argv);
    const kafkaInline = kafkaInlineConfigs(argv);
    if (sets.broken || literals.broken || kafkaFiles.broken || helmFiles.broken || kafkaInline.broken) {
      return checked(localRefusal("check_config", gateContext, "config-unreadable", "ksre:violation-category/missing-precondition"), { ...meta, local: true });
    }
    const inline = { ...(sets.values ?? {}), ...(literals.values ?? {}) };

    const commandReply = await callVerifier("check_command", { command: argv, gate_context: gateContext }, withGate);
    remember(commandReply);
    const commandResult = commandReply.envelope?.result;
    const commandViolations = Array.isArray(commandResult?.violations) ? commandResult.violations : [];
    if (
      commandResult
      && !commandResult.failure_mode
      && commandViolations.length > 0
      && commandViolations.every((item) => item?.rule === "verifier:rule/unguarded-destructive")
      && kafkaInline.checks.length > 0
    ) {
      for (const entry of kafkaInline.checks) {
        const configReply = await callVerifier("check_config", {
          scope: entry.scope,
          config: entry.config,
          gate_context: gateContext,
        }, withGate);
        remember(configReply);
        if (!configReply.envelope || configReply.envelope.result?.failure_mode) return checked(configReply.envelope, meta);
        if (configReply.envelope.result?.verdict !== "pass") {
          return checked(mergeConfigOntoCommand(commandReply.envelope, configReply.envelope), meta);
        }
      }
      return checked(commandReply.envelope, meta);
    }
    if (!commandReply.envelope || commandReply.envelope.result?.verdict !== "pass") return checked(commandReply.envelope, meta);
    for (const file of files.files) {
      const loaded = await readManifest(file, withGate);
      if (loaded.envelope) return checked(loaded.envelope, { ...meta, local: true });
      const manifestReply = await callVerifier("check_manifest", { manifest_yaml: loaded.text, gate_context: gateContext }, withGate);
      remember(manifestReply);
      if (manifestReply.envelope.result?.verdict !== "pass") return checked(manifestReply.envelope, meta);
    }
    if (Object.keys(inline).length) {
      const configReply = await callVerifier("check_config", {
        scope: scopeFor(argv, Object.keys(inline).join(" ")),
        config: inline,
        gate_context: gateContext,
      }, withGate);
      remember(configReply);
      if (configReply.envelope.result?.verdict !== "pass") return checked(configReply.envelope, meta);
    }
    for (const entry of kafkaInline.checks) {
      const configReply = await callVerifier("check_config", {
        scope: entry.scope,
        config: entry.config,
        gate_context: gateContext,
      }, withGate);
      remember(configReply);
      if (configReply.envelope.result?.verdict !== "pass") return checked(configReply.envelope, meta);
    }
    const configFiles = [
      ...kafkaFiles.entries.map((entry) => ({ label: entry.flag, path: entry.path })),
      ...helmFiles.entries.map((entry) => ({ label: entry.key, path: entry.path })),
    ];
    for (const entry of configFiles) {
      const loaded = await readProperties(entry.path, withGate);
      if (loaded.envelope) return checked(loaded.envelope, { ...meta, local: true });
      const configReply = await callVerifier("check_config", {
        scope: scopeFor(argv, entry.label),
        config: loaded.config,
        gate_context: gateContext,
      }, withGate);
      remember(configReply);
      if (configReply.envelope.result?.verdict !== "pass") return checked(configReply.envelope, meta);
    }
    passed = commandReply.envelope;
  }
  return checked(passed, meta);
}

const REFUSING_VERDICTS = new Set(["repair", "block", "escalate"]);

// True when a review the verifier path produced stops the call. A checked
// review runs only with execute true, which permitsExecution gives to a
// tool-execution pass and to nothing else. A verdict of repair, block or
// escalate refuses even in a review that says execute: escalate means every
// deterministic precondition passed and a person must still approve, and that
// approval is never given by running the call.
export function reviewRefuses(review) {
  if (!review || review.checked !== true) return false;
  return review.execute !== true || REFUSING_VERDICTS.has(review.verdict);
}

// The write gate's word is kept when it already refuses the call. allow and
// ask still have to pass the verifier, and a miss there is block.
export async function enforceShellWithVerifier(command, environments, options = {}) {
  const decision = enforceShell(command, environments, options);
  if (decision.action !== "allow" && decision.action !== "ask") return decision;
  const review = await verifyGatedCommand(command, { ...options, gateContext: "tool-execution" });
  if (!reviewRefuses(review)) return decision;
  return {
    ...decision,
    allow: false,
    kind: "block",
    action: "block",
    reason: review.reason,
    verifier: review,
  };
}
