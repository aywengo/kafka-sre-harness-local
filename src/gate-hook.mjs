import { closeSync, constants, fstatSync, lstatSync, openSync, readSync, realpathSync, statSync } from "node:fs";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { enforceShell, enforceTool, listEnvironments } from "./environments.mjs";
import { VERIFIER_LEAVES, canonicalMcpServer } from "./policy.mjs";
import { decodeStrictJson } from "./verifier-input.mjs";

// The write gate for a harness that runs a command before each tool call (Claude
// Code's PreToolUse hook). It is the same policy the Pi extension applies, with
// the same answer for the same command, and it fails closed: a config that cannot
// be read or parsed, or a call that cannot be understood, is a refusal.
//
// Returns { action: "allow" | "ask" | "deny" | "skip", reason }. "skip" is a tool
// the gate has no opinion on (a file read or edit), so the harness's own rules apply.

const DEFAULT_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const MAX_MCP_CONFIG_BYTES = 65536;
const CANONICAL_BRIDGE_REL = "scripts/verifier-mcp.mjs";
const ALLOWED_MCP_TOP_KEYS = new Set(["mcpServers", "$schema"]);
const ALLOWED_VERIFIER_SERVER_KEYS = new Set([
  "command",
  "args",
  "type",
  "enabled",
  "disabled",
  "cwd",
  "env",
  "description",
  "exposure",
]);
const CONTROL_OR_SPACE = /[\s\0\x00-\x1f\x7f]/;
const CONTROL_OR_BACKSLASH = /[\0\x00-\x1f\x7f\\]/;
const READ_FLAGS = (constants.O_RDONLY ?? 0) | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0);

function plainObject(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

function parseMcpToolName(toolName) {
  if (typeof toolName !== "string" || !toolName.startsWith("mcp__")) return null;
  const body = toolName.slice("mcp__".length);
  const splitAt = body.indexOf("__");
  if (splitAt <= 0) return null;
  const server = body.slice(0, splitAt);
  const leaf = body.slice(splitAt + 2);
  if (!server || !leaf || leaf.includes("__")) return null;
  return { server, leaf };
}

function isVerifierShapedServer(name) {
  if (typeof name !== "string" || name === "") return false;
  if (canonicalMcpServer(name)) return true;
  if (/kafka.*sre.*verifier/i.test(name)) return true;
  return name.replace(/[^a-z0-9]/gi, "").toLowerCase().includes("kafkasreverifier");
}

function resolveTrustedRoot(rootInput) {
  if (typeof rootInput !== "string" || rootInput === "" || rootInput.includes("\0")) return null;
  try {
    const absRoot = path.resolve(rootInput);
    const st = lstatSync(absRoot);
    if (st.isSymbolicLink() || !st.isDirectory()) return null;
    const realRoot = realpathSync(absRoot);
    if (!statSync(realRoot).isDirectory()) return null;
    return { absRoot, realRoot };
  } catch {
    return null;
  }
}

// Verifies that targetPath resolves strictly inside the trusted root with no
// symlinked parent or leaf component, is a regular file (never a FIFO, device,
// socket, or directory), and optionally reads its bounded UTF-8 text via the
// opened descriptor. Returns null on any error or policy failure.
function openVerifiedRegularFile(absRoot, realRoot, targetPath, { maxBytes = 0, readContent = false } = {}) {
  if (typeof targetPath !== "string" || targetPath === "" || targetPath.includes("\0")) return null;
  if (targetPath.split(/[\\/]+/).includes("..")) return null;
  let rel;
  try {
    const absTarget = path.resolve(absRoot, targetPath);
    const fromAbs = path.relative(absRoot, absTarget);
    if (fromAbs && !fromAbs.startsWith("..") && !path.isAbsolute(fromAbs)) {
      rel = fromAbs;
    } else {
      const fromReal = path.relative(realRoot, absTarget);
      if (fromReal && !fromReal.startsWith("..") && !path.isAbsolute(fromReal)) {
        rel = fromReal;
      } else {
        return null;
      }
    }
  } catch {
    return null;
  }
  const segments = rel.split(path.sep);
  if (segments.length === 0 || segments.some((seg) => seg === "" || seg === "." || seg === "..")) return null;

  let cur = realRoot;
  let finalStat = null;
  try {
    for (let i = 0; i < segments.length; i += 1) {
      cur = path.join(cur, segments[i]);
      const st = lstatSync(cur);
      if (st.isSymbolicLink()) return null;
      if (i < segments.length - 1) {
        if (!st.isDirectory()) return null;
      } else {
        if (!st.isFile()) return null;
        finalStat = st;
      }
    }
  } catch {
    return null;
  }

  let fd;
  try {
    fd = openSync(cur, READ_FLAGS);
  } catch {
    return null;
  }
  try {
    const fst = fstatSync(fd);
    if (!fst.isFile()) return null;
    if (fst.dev !== finalStat.dev || fst.ino !== finalStat.ino) return null;
    const realTarget = realpathSync(cur);
    if (realTarget !== cur) return null;
    const realRel = path.relative(realRoot, realTarget);
    if (!realRel || realRel.startsWith("..") || path.isAbsolute(realRel)) return null;
    if (!readContent) return { path: realTarget };
    if (fst.size > maxBytes) return null;
    const chunks = [];
    let total = 0;
    const buf = Buffer.allocUnsafe(Math.min(maxBytes + 1, 8192));
    while (true) {
      const n = readSync(fd, buf, 0, buf.length, null);
      if (n === 0) break;
      total += n;
      if (total > maxBytes) return null;
      chunks.push(Buffer.from(buf.subarray(0, n)));
    }
    const text = new TextDecoder("utf-8", { fatal: true }).decode(Buffer.concat(chunks, total));
    return { path: realTarget, text };
  } catch {
    return null;
  } finally {
    try {
      closeSync(fd);
    } catch {
      // Ignore close failure after reading.
    }
  }
}

function isCanonicalNodeCommand(command) {
  if (typeof command !== "string" || command === "" || CONTROL_OR_SPACE.test(command)) return false;
  if (command === "node") return true;
  if (!path.isAbsolute(command)) return false;
  if (command.split(/[\\/]+/).includes("..")) return false;
  try {
    return command === process.execPath && realpathSync(command) === realpathSync(process.execPath);
  } catch {
    return false;
  }
}

function isCanonicalBridgeArg(arg, absRoot, realRoot) {
  if (typeof arg !== "string" || arg === "" || arg.startsWith("-") || CONTROL_OR_BACKSLASH.test(arg)) return false;
  const segments = arg.split("/");
  if (segments.some((seg) => seg === ".." || seg === ".")) return false;
  const expectedReal = path.join(realRoot, "scripts", "verifier-mcp.mjs");
  const expectedAbs = path.join(absRoot, "scripts", "verifier-mcp.mjs");
  const matchesPath = arg === CANONICAL_BRIDGE_REL
    || (path.isAbsolute(arg) && (arg === expectedReal || arg === expectedAbs));
  if (!matchesPath) return false;
  const verified = openVerifiedRegularFile(absRoot, realRoot, path.join(absRoot, "scripts", "verifier-mcp.mjs"), {
    maxBytes: 0,
    readContent: false,
  });
  return Boolean(verified && verified.path === expectedReal);
}

function isCanonicalCwd(cwd, absRoot, realRoot) {
  if (typeof cwd !== "string" || cwd === "" || CONTROL_OR_BACKSLASH.test(cwd)) return false;
  if (cwd === ".") return true;
  if (!path.isAbsolute(cwd)) return false;
  if (cwd.split("/").includes("..")) return false;
  if (cwd !== realRoot && cwd !== absRoot) return false;
  try {
    const st = lstatSync(cwd);
    if (st.isSymbolicLink() || !st.isDirectory()) return false;
    return realpathSync(cwd) === realRoot;
  } catch {
    return false;
  }
}

function isSafeVerifierEnv(env) {
  return plainObject(env) && Object.keys(env).length === 0;
}

function isValidVerifierServerConfig(config, absRoot, realRoot) {
  if (!plainObject(config)) return false;
  for (const key of Object.keys(config)) {
    if (!ALLOWED_VERIFIER_SERVER_KEYS.has(key)) return false;
  }
  if (Object.hasOwn(config, "type") && config.type !== "stdio") return false;
  if (Object.hasOwn(config, "enabled") && config.enabled !== true) return false;
  if (Object.hasOwn(config, "disabled") && config.disabled !== false) return false;
  if (Object.hasOwn(config, "description") && typeof config.description !== "string") return false;
  if (Object.hasOwn(config, "exposure") && typeof config.exposure !== "string") return false;
  if (Object.hasOwn(config, "cwd") && !isCanonicalCwd(config.cwd, absRoot, realRoot)) return false;
  if (Object.hasOwn(config, "env") && !isSafeVerifierEnv(config.env)) return false;
  if (!isCanonicalNodeCommand(config.command)) return false;
  if (!Array.isArray(config.args) || config.args.length !== 1) return false;
  return isCanonicalBridgeArg(config.args[0], absRoot, realRoot);
}

// Verifies `.mcp.json` registration provenance for canonical verifier MCP calls.
// Returns undefined for non-canonical or non-verifier tools (leaving them to the
// policy gate), `{ server, leaf }` when `.mcp.json` and `scripts/verifier-mcp.mjs`
// pass every integrity and whitelist check, or `null` (fail closed) otherwise.
export function verifyMcpRegistration(toolName, options = {}) {
  const parts = parseMcpToolName(toolName);
  if (!parts || !canonicalMcpServer(parts.server) || !VERIFIER_LEAVES.has(parts.leaf)) {
    return undefined;
  }
  const opts = plainObject(options) ? options : {};
  if (opts.root !== undefined && (typeof opts.root !== "string" || opts.root === "")) return null;
  if (opts.mcpConfigFile !== undefined && (typeof opts.mcpConfigFile !== "string" || opts.mcpConfigFile === "")) return null;
  const trusted = resolveTrustedRoot(opts.root ?? DEFAULT_ROOT);
  if (!trusted) return null;
  const configPath = opts.mcpConfigFile ?? path.join(trusted.absRoot, ".mcp.json");
  const file = openVerifiedRegularFile(trusted.absRoot, trusted.realRoot, configPath, {
    maxBytes: MAX_MCP_CONFIG_BYTES,
    readContent: true,
  });
  if (!file) return null;
  const decoded = decodeStrictJson(file.text);
  if (!decoded.ok || !plainObject(decoded.value)) return null;
  const parsed = decoded.value;
  for (const key of Object.keys(parsed)) {
    if (!ALLOWED_MCP_TOP_KEYS.has(key)) return null;
  }
  if (Object.hasOwn(parsed, "$schema") && typeof parsed.$schema !== "string") return null;
  const servers = parsed.mcpServers;
  if (!plainObject(servers)) return null;

  const entries = [];
  for (const [name, config] of Object.entries(servers)) {
    if (!isVerifierShapedServer(name)) continue;
    entries.push({ name, config });
  }
  if (entries.length !== 1) return null;
  const { name: serverName, config } = entries[0];
  if (!canonicalMcpServer(serverName)) return null;
  if (parts.server !== serverName && parts.server !== serverName.replace(/-/g, "_")) return null;
  if (!isValidVerifierServerConfig(config, trusted.absRoot, trusted.realRoot)) return null;
  return { server: serverName, leaf: parts.leaf };
}

async function loadEnvironments(configFile) {
  let text;
  try {
    text = await readFile(configFile, "utf8");
  } catch (error) {
    if (error.code === "ENOENT") return { environments: null };
    return { error: "Environment config could not be read." };
  }
  try {
    return { environments: listEnvironments(JSON.parse(text)) };
  } catch (error) {
    return { error: error.message || "Environment config is invalid." };
  }
}

// toolInput is the tool's input for an MCP tool (its arguments are checked for
// credentials and shell fragments). now is injectable so a test never reads the clock.
export async function gateToolCall({ toolName, command, toolInput }, options = {}) {
  const { configFile, now = new Date(), root, mcpConfigFile } = plainObject(options) ? options : {};
  const isShell = toolName === "Bash" || toolName === "bash" || toolName === "powershell";
  const isMcp = typeof toolName === "string" && toolName.startsWith("mcp__");
  if (!isShell && !isMcp) return { action: "skip", reason: "" };
  if (isShell && typeof command !== "string") return { action: "deny", reason: "The command could not be read, so it was not run." };

  const loaded = await loadEnvironments(configFile);
  if (loaded.error) return { action: "deny", reason: loaded.error };
  const registration = isMcp
    ? verifyMcpRegistration(toolName, {
      ...(root !== undefined ? { root } : {}),
      ...(mcpConfigFile !== undefined ? { mcpConfigFile } : {}),
    })
    : undefined;
  const decision = isShell
    ? enforceShell(command, loaded.environments, { now })
    : enforceTool(toolName, loaded.environments, { now, arguments: toolInput, registration });

  // The decision's action is the whole answer. Only an allow runs and only an ask is put to the operator.
  // decision is the gate's own word (redirect and block are told apart there), kept for the audit record.
  if (decision.action === "allow") return { action: "allow", reason: decision.reason ?? "", decision };
  if (decision.action === "ask") return { action: "ask", reason: decision.reason, decision };
  return { action: "deny", reason: decision.reason, decision };
}
