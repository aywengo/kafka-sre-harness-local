import { constants } from "node:fs";
import { access, chmod, lstat, mkdir, mkdtemp, readFile, readdir, realpath, stat, writeFile } from "node:fs/promises";
import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import { decisionFields, failedReviewFields, hashRequest, recordAudit, reviewFields, serviceFields } from "./audit.mjs";
import { shellQuote } from "./dig.mjs";
import { enforceArgv, listEnvironments } from "./environments.mjs";
import { verifyGatedCommand } from "./verifier-execution.mjs";

// The boundary around OpenCode. OpenCode has no hook this repository can rely on
// to stop a tool call, so the boundary is a launcher that refuses to start it
// unless every check passes, and a directory of shims first on PATH. A shim runs
// the same policy Pi and Claude Code call and starts the real binary only when
// the answer is allow and the verifier passes. Everything here fails closed.

// The same text scripts/claude-gate.mjs gives when the verifier call itself fails.
const VERIFIER_FAILURE = "Verifier verdict block. Claim status unverified. Violation codes: ksre:violation-category/verifier-failure. Rules: verifier:rule/evaluation-error. Failure mode malformed-reply.";

const ALWAYS_SHIMMED = ["kubectl", "oc", "helm"];
const KAFKA_TOOL = /^kafka-[a-z0-9-]+(?:\.sh)?$/;
const SHIM_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]*$/;

// ---- the environments file ---------------------------------------------------------------------------

export async function checkEnvironmentConfig(configFile) {
  let text;
  try {
    text = await readFile(configFile, "utf8");
  } catch (error) {
    if (error?.code === "ENOENT") return { ok: false, reason: `The environments file ${configFile} does not exist. OpenCode runs only against a file that says every environment is read-only.` };
    return { ok: false, reason: `The environments file ${configFile} could not be read.` };
  }
  let environments;
  try {
    environments = listEnvironments(JSON.parse(text));
  } catch (error) {
    return { ok: false, reason: `The environments file ${configFile} is not usable: ${error?.message || "it is invalid"}` };
  }
  if (environments.length === 0) return { ok: false, reason: `The environments file ${configFile} holds no environment, so there is nothing that says read-only.` };
  const open = environments.filter((env) => env.trust !== "read-only");
  if (open.length > 0) {
    return { ok: false, reason: `OpenCode runs only when every environment is read-only. Not read-only: ${open.map((env) => `${env.name} (${env.trust})`).join(", ")}.` };
  }
  return { ok: true, environments };
}

// ---- the committed OpenCode project config -----------------------------------------------------------

const EXTRA_CONFIGS = [
  "opencode.jsonc",
  path.join(".opencode", "opencode.json"),
  path.join(".opencode", "opencode.jsonc"),
  path.join(".opencode", "plugin"),
  path.join(".opencode", "plugins"),
];

// The one policy the launcher accepts. opencode.json must equal this exactly.
export const OPENCODE_POLICY = {
  permissions: [
    { action: "shell", resource: "*", effect: "ask" },
    { action: "edit", resource: "*", effect: "ask" },
  ],
};

export async function checkOpenCodePolicy(root) {
  const file = path.join(root, "opencode.json");
  let text;
  try {
    text = await readFile(file, "utf8");
  } catch {
    return { ok: false, reason: `${file} is missing or unreadable. It holds the rule that makes OpenCode ask before it runs a command or edits a file.` };
  }
  let config;
  try {
    config = JSON.parse(text);
  } catch {
    return { ok: false, reason: `${file} is not valid JSON.` };
  }
  // JSON.parse keeps the last of two equal keys, so the text itself must match too.
  if (!isDeepStrictEqual(config, OPENCODE_POLICY) || text.replace(/\s+/g, "") !== JSON.stringify(OPENCODE_POLICY)) {
    return { ok: false, reason: `${file} differs from the shipped policy. It must be exactly ${JSON.stringify(OPENCODE_POLICY)}, with no other key, rule or value.` };
  }
  for (const extra of EXTRA_CONFIGS) {
    try {
      await lstat(path.join(root, extra));
      return { ok: false, reason: `${path.join(root, extra)} exists. OpenCode may load it or let it override opencode.json, and it is not checked here. Remove it.` };
    } catch (error) {
      if (error?.code !== "ENOENT") return { ok: false, reason: `${path.join(root, extra)} could not be checked.` };
    }
  }
  return { ok: true, reason: "" };
}

// ---- the OpenCode version ----------------------------------------------------------------------------

// The permissions rule list is the V2 schema, so only a major version of 2 or more is accepted.
export function checkOpenCodeVersion(text) {
  const match = /^(?:opencode\s+)?v?(\d+)\.(\d+)\.(\d+)(?:[-+][0-9A-Za-z.+-]*)?$/i.exec(String(text ?? "").trim());
  if (!match) return { ok: false, reason: "The OpenCode version could not be read from its --version output.", version: null };
  const version = `${match[1]}.${match[2]}.${match[3]}`;
  if (Number(match[1]) < 2) return { ok: false, reason: `OpenCode ${version} is too old. The boundary needs OpenCode 2 or later, whose project config uses the permissions rule list.`, version };
  return { ok: true, reason: "", version };
}

// ---- the gate ----------------------------------------------------------------------------------------

// The decision for one command that is already a list of words. The environments
// file is read again on every call, so a file edited mid-session fails closed.
// The verifier is given the same list the gate saw: no word is quoted back into
// a string, because re-quoting is where a bypass would hide.
// When auditDir is given, every decision leaves one audit record there (see
// src/audit.mjs). The record never changes the returned value.
export async function gateArgv(argv, { configFile, now = new Date(), verify, auditDir } = {}) {
  const verifyArgv = verify ?? ((words) => verifyGatedCommand(words, { gateContext: "tool-execution" }));
  const settle = async (result, parts = {}) => {
    await auditArgv(auditDir, argv, result, parts, now);
    return result;
  };
  if (!Array.isArray(argv) || argv.length === 0 || argv.some((word) => typeof word !== "string")) {
    return settle({ run: false, word: "block", reason: "The command could not be read, so it was not run.", source: "gate" });
  }
  const loaded = await checkEnvironmentConfig(configFile);
  if (!loaded.ok) return settle({ run: false, word: "block", reason: loaded.reason, source: "config" });

  const decision = enforceArgv(argv, loaded.environments, { now });
  if (decision.action !== "allow") {
    const word = decision.action;
    const reason = word === "ask" ? `${decision.reason} An ask cannot be put to the operator here, so it was refused.` : decision.reason;
    return settle({ run: false, word, reason, source: "gate" }, { decision });
  }

  let review;
  try {
    review = await verifyArgv(argv);
  } catch {
    return settle({ run: false, word: "block", reason: VERIFIER_FAILURE, source: "verifier" }, { decision, failed: true });
  }
  if (review?.checked !== true || review.execute !== true) {
    const reason = review?.checked === true && review.reason ? review.reason : "The verifier did not check the command, so it was not run.";
    return settle({ run: false, word: "block", reason, source: "verifier" }, { decision, review });
  }
  return settle({ run: true, word: "allow", reason: decision.reason ?? "", source: "verifier" }, { decision, review });
}

// One record for one decision. It never throws. A command is hashed as its
// words joined by a space, so the same command hashes the same at every entry point.
async function auditArgv(dir, argv, result, { decision, review, failed = false }, now) {
  if (!dir) return;
  try {
    const placed = decisionFields(decision);
    await recordAudit(dir, {
      event: "gate",
      source: "opencode",
      tool: "gate",
      requestKind: "command",
      requestHash: hashRequest(Array.isArray(argv) && argv.every((word) => typeof word === "string") ? argv.join(" ") : argv),
      ...placed,
      gate: { ...placed.gate, action: decision?.action ?? (result.source === "gate" ? result.word : null) },
      verifier: failed ? failedReviewFields() : reviewFields(review),
      service: serviceFields(failed ? null : review),
      finalVerdict: result.word,
      operator: "not-asked",
    }, now);
  } catch {
    // Not written. The decision is already made.
  }
}

// ---- the shims ---------------------------------------------------------------------------------------

async function isExecutableFile(file) {
  try {
    if (!(await stat(file)).isFile()) return false;
    await access(file, constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

function pathEntries(pathValue) {
  return String(pathValue ?? "").split(path.delimiter).filter((entry) => entry !== "");
}

export async function shimNames(pathValue) {
  const names = new Set(ALWAYS_SHIMMED);
  for (const dir of pathEntries(pathValue)) {
    let entries;
    try {
      entries = await readdir(dir);
    } catch {
      continue;
    }
    for (const name of entries) {
      if (!KAFKA_TOOL.test(name) || name.startsWith("kafka-sre")) continue;
      if (await isExecutableFile(path.join(dir, name))) names.add(name);
    }
  }
  return [...names].sort();
}

// One small sh file per name. Every baked-in path is single-quoted, and the
// arguments are passed on as they came ("$@"), never joined or split again.
export async function writeShims(dir, names, { node, runner }) {
  const wanted = [...new Set(names)];
  for (const name of wanted) {
    if (!SHIM_NAME.test(name)) throw new Error(`"${name}" cannot be a shim name.`);
  }
  await mkdir(dir, { recursive: true, mode: 0o700 });
  for (const name of wanted) {
    const file = path.join(dir, name);
    await writeFile(file, `#!/bin/sh\nexec ${shellQuote(node)} ${shellQuote(runner)} ${shellQuote(dir)} ${shellQuote(name)} "$@"\n`, { mode: 0o755 });
    await chmod(file, 0o755);
  }
}

// A fresh folder for one launch, under <root>/.state/opencode-shims. Nothing in
// another launch's folder is touched. Refused when .state or the parent folder
// is a symbolic link or not a directory.
export async function createShimDir(root) {
  const stateDir = path.join(root, ".state");
  const parent = path.join(stateDir, "opencode-shims");
  if (root.includes(path.delimiter)) {
    return { ok: false, reason: `The project folder path contains "${path.delimiter}", the PATH separator, so the shim folder cannot be one PATH entry. Use a folder whose path has none.` };
  }
  for (const dir of [stateDir, parent]) {
    let info = null;
    try {
      info = await lstat(dir);
    } catch (error) {
      if (error?.code !== "ENOENT") return { ok: false, reason: `${dir} could not be checked.` };
    }
    if (info && (info.isSymbolicLink() || !info.isDirectory())) {
      return { ok: false, reason: `${dir} is a symbolic link or not a directory. The shims are not written through it. Remove it.` };
    }
  }
  await mkdir(parent, { recursive: true, mode: 0o700 });
  return { ok: true, reason: "", dir: await mkdtemp(path.join(parent, "launch-")) };
}

// The binary must be OpenCode by name: its base name, without an extension such as .exe, starts with "opencode".
export function checkOpenCodeBinaryName(bin) {
  const base = path.basename(String(bin ?? ""));
  const stem = base.slice(0, base.length - path.extname(base).length).toLowerCase();
  if (!stem.startsWith("opencode")) return { ok: false, reason: `The binary "${base}" is not an OpenCode binary. Its name must start with "opencode".` };
  return { ok: true, reason: "" };
}

async function realOrResolved(target) {
  try {
    return await realpath(target);
  } catch {
    return path.resolve(target);
  }
}

const SHIM_PARENT_NAME = "opencode-shims";

// The folder that holds every launch's shim folder, when `shimDir` is a launch
// folder or that parent itself. Otherwise the given folder alone is the shim area.
function shimArea(shimDir) {
  const given = path.resolve(shimDir);
  if (path.basename(given) === SHIM_PARENT_NAME) return given;
  if (path.basename(path.dirname(given)) === SHIM_PARENT_NAME) return path.dirname(given);
  return given;
}

function isWithin(area, target) {
  const relative = path.relative(area, target);
  return relative === "" || (!relative.startsWith("..") && !path.isAbsolute(relative));
}

// The first executable called `name` on PATH that is not in any launch's shim
// folder, so two launches whose folders are both on PATH never find each other.
export async function findReal(name, pathValue, shimDir) {
  if (!SHIM_NAME.test(String(name))) return null;
  const area = await realOrResolved(shimArea(shimDir));
  for (const entry of pathEntries(pathValue)) {
    const dir = path.resolve(entry);
    if (isWithin(area, await realOrResolved(dir))) continue;
    const candidate = path.join(dir, name);
    if (!(await isExecutableFile(candidate))) continue;
    if (isWithin(area, path.dirname(await realOrResolved(candidate)))) continue;
    return candidate;
  }
  return null;
}
