#!/usr/bin/env node
// Starts OpenCode only when the boundary holds.
//
//   node scripts/opencode-safe.mjs [--check] [--opencode-bin <name-or-path>] [--] [opencode args...]
//
// Those two options are the launcher's own, and only before the first other
// argument. Everything else goes to OpenCode untouched. The checks run in order
// and the first failure prints one refusal line and exits 1 without starting
// OpenCode:
//   1. this is not Windows (the shims are POSIX sh files)
//   2. every environment in the environments file is read-only
//   3. the committed opencode.json asks before a command or an edit
//   4. the OpenCode binary has a name that starts with "opencode" and is on PATH
//   5. it is OpenCode 2 or later
// Then a fresh folder for this launch is made under .state/opencode-shims (a
// symbolic link or a non-directory there is refused), the shims are written
// into it, and OpenCode starts with that folder first on PATH. The folder stays
// after OpenCode exits, on purpose: a job the session left behind keeps that
// PATH, and its shims keep running the gate. The launcher removes its folder
// only after --check or when a step fails before OpenCode starts. Nothing
// prunes old folders, and a launch never touches another launch's folder. A shim runs the write gate and the
// verifier before it starts kubectl, oc, helm or a kafka-* tool.
// Variables whose name starts with OPENCODE_CONFIG are removed from the
// environment OpenCode gets, and --check names any it would remove.
// --check does every step except starting OpenCode.
//
// KAFKA_SRE_OPENCODE_ROOT names another project folder. It is meant for tests
// and is honoured whenever it is set. It changes where opencode.json, .state
// and the working directory are, and nothing else.
import { spawn } from "node:child_process";
import { realpath, rm, stat, access } from "node:fs/promises";
import { constants } from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { COMMAND } from "../src/dig.mjs";
import { checkEnvironmentConfig, checkOpenCodeBinaryName, checkOpenCodePolicy, checkOpenCodeVersion, createShimDir, findReal, shimNames, writeShims } from "../src/opencode-boundary.mjs";

const harnessRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const root = path.resolve(process.env.KAFKA_SRE_OPENCODE_ROOT || harnessRoot);
const runner = path.join(harnessRoot, "scripts", "opencode-shim.mjs");
const VERSION_TIMEOUT_MS = 15_000;

class Refused extends Error {}

function refuse(reason) {
  throw new Refused(reason);
}

function parseArgs(args) {
  let check = false;
  let bin = null;
  let index = 0;
  while (index < args.length) {
    if (args[index] === "--check") {
      check = true;
      index += 1;
    } else if (args[index] === "--opencode-bin") {
      if (args[index + 1] === undefined) refuse("--opencode-bin needs the name or path of the OpenCode binary.");
      bin = args[index + 1];
      index += 2;
    } else if (args[index] === "--") {
      index += 1;
      break;
    } else {
      break;
    }
  }
  return { check, bin, rest: args.slice(index) };
}

async function isExecutable(file) {
  try {
    if (!(await stat(file)).isFile()) return false;
    await access(file, constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

// The OpenCode binary: a path as given, or a name found on PATH outside the shim directory.
async function resolveBinary(value, shimDir) {
  const wanted = value ?? "opencode";
  if (!COMMAND.test(wanted)) refuse('--opencode-bin must be a name or path, with no spaces or shell characters.');
  const named = checkOpenCodeBinaryName(wanted);
  if (!named.ok) refuse(named.reason);
  const found = wanted.includes("/") ? path.resolve(wanted) : await findReal(wanted, process.env.PATH, shimDir);
  if (!found || !(await isExecutable(found))) refuse(`OpenCode was not found (${wanted}). Install OpenCode 2 or later and put it on PATH.`);
  let real = found;
  try {
    real = await realpath(found);
  } catch {
    // The path as found is used.
  }
  const shims = await realpath(shimDir).catch(() => path.resolve(shimDir));
  const inside = path.relative(shims, path.dirname(real));
  if (inside === "" || (!inside.startsWith("..") && !path.isAbsolute(inside))) refuse("The OpenCode binary is in the shim directory.");
  return found;
}

// OpenCode reads config from OPENCODE_CONFIG, OPENCODE_CONFIG_CONTENT, OPENCODE_CONFIG_DIR
// and similar variables, which could override opencode.json. None of them is passed on.
function withoutConfigVariables(source) {
  const env = {};
  const removed = [];
  for (const [name, value] of Object.entries(source)) {
    if (name.startsWith("OPENCODE_CONFIG")) removed.push(name);
    else env[name] = value;
  }
  return { env, removed: removed.sort() };
}

function probeVersion(bin) {
  return new Promise((resolve) => {
    let out = "";
    let settled = false;
    const done = (value) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(value);
    };
    const child = spawn(bin, ["--version"], { stdio: ["ignore", "pipe", "ignore"], shell: false, env: withoutConfigVariables(process.env).env });
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      done("");
    }, VERSION_TIMEOUT_MS);
    child.stdout.setEncoding("utf8");
    child.stdout.on("data", (chunk) => {
      if (out.length < 4096) out += chunk;
    });
    child.on("error", () => done(""));
    child.on("close", (code) => done(code === 0 ? out : ""));
  });
}

function exitCodeOf(code, signal) {
  return signal ? 128 + (os.constants.signals[signal] ?? 0) : (code ?? 1);
}

async function main() {
  const { check, bin, rest } = parseArgs(process.argv.slice(2));
  const say = (line) => {
    if (check) process.stdout.write(`ok: ${line}\n`);
  };

  if (process.platform === "win32") refuse("This launcher needs a POSIX system. The shims are sh files, so on Windows OpenCode is not started.");
  say("not Windows");

  const configFile = path.resolve(process.env.KAFKA_SRE_CONFIG || path.join(root, "config", "clusters.json"));
  const environments = await checkEnvironmentConfig(configFile);
  if (!environments.ok) refuse(environments.reason);
  say(`${environments.environments.length} environment${environments.environments.length === 1 ? "" : "s"}, all read-only`);

  const policy = await checkOpenCodePolicy(root);
  if (!policy.ok) refuse(policy.reason);
  say("opencode.json asks before a command or an edit");
  const removedVariables = withoutConfigVariables(process.env).removed;
  if (removedVariables.length > 0) say(`removed from OpenCode's environment: ${removedVariables.join(", ")}`);

  const shimParent = path.join(root, ".state", "opencode-shims");
  const binary = await resolveBinary(bin, shimParent);
  say(`OpenCode found at ${binary}`);

  const version = checkOpenCodeVersion(await probeVersion(binary));
  if (!version.ok) refuse(version.reason);
  say(`OpenCode ${version.version}`);

  const made = await createShimDir(root);
  if (!made.ok) refuse(made.reason);
  const shimDir = made.dir;
  // The folder is kept once OpenCode has been started, so a job the session left
  // behind, whose PATH still names it, stays gated. It is removed only after
  // --check or when a step fails before OpenCode starts. Only this launch's own
  // folder is ever removed.
  let started = false;
  try {
    const names = await shimNames(process.env.PATH);
    await writeShims(shimDir, names, { node: process.execPath, runner });
    say(`${names.length} shims in ${shimDir}`);
    if (check) return 0;
    started = true;
    return await startOpenCode(binary, rest, shimDir, configFile);
  } finally {
    if (!started) await rm(shimDir, { recursive: true, force: true }).catch(() => {});
  }
}

function startOpenCode(binary, rest, shimDir, configFile) {
  return new Promise((resolve) => {
    const child = spawn(binary, rest, {
      cwd: root,
      stdio: "inherit",
      shell: false,
      env: { ...withoutConfigVariables(process.env).env, PATH: `${shimDir}${path.delimiter}${process.env.PATH ?? ""}`, KAFKA_SRE_CONFIG: configFile },
    });
    for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"]) {
      process.on(signal, () => {
        try {
          child.kill(signal);
        } catch {
          // The child is already gone.
        }
      });
    }
    child.on("error", (error) => {
      process.stderr.write(`Kafka SRE OpenCode boundary: OpenCode could not be started: ${error.code || error.message}\n`);
      resolve(127);
    });
    child.on("exit", (code, signal) => resolve(exitCodeOf(code, signal)));
  });
}

let code;
try {
  code = await main();
} catch (error) {
  const reason = error instanceof Refused ? error.message : `the boundary could not be checked: ${error?.message || "unknown error"}`;
  await new Promise((resolve) => process.stderr.write(`Kafka SRE OpenCode boundary: refused: ${reason}\n`, resolve));
  code = 1;
}
await new Promise((resolve) => process.stdout.write("", resolve));
process.exit(code);
