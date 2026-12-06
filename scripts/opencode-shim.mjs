#!/usr/bin/env node
// What a shim in the OpenCode shim directory runs:
//
//   node scripts/opencode-shim.mjs <shimDir> <name> [args...]
//
// It asks the same write gate and verifier as Pi and Claude Code about
// `<name> args...` and starts the real binary only when both say go. The
// arguments reach the real binary exactly as they came. A refusal exits 126 and
// never starts the real binary. Any error is a refusal too: the whole script is
// wrapped so a crash cannot fall through to running the command.
import { spawn } from "node:child_process";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { resolveAuditDir } from "../src/audit.mjs";
import { findReal, gateArgv } from "../src/opencode-boundary.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

// One line on stderr, then the exit. The exit waits for the write, so a pipe
// that is slow to drain does not lose the line.
async function finish(code, text) {
  if (text) await new Promise((resolve) => process.stderr.write(`${String(text).replace(/\s+/g, " ").trim()}\n`, resolve));
  process.exit(code);
}

function run(file, args) {
  return new Promise((resolve) => {
    const child = spawn(file, args, { stdio: "inherit", shell: false });
    const forward = (signal) => () => {
      try {
        child.kill(signal);
      } catch {
        // The child is already gone.
      }
    };
    process.on("SIGINT", forward("SIGINT"));
    process.on("SIGTERM", forward("SIGTERM"));
    child.on("error", (error) => {
      process.stderr.write(`Kafka SRE OpenCode shim: could not start ${file}: ${error.code || error.message}\n`);
      resolve(error.code === "ENOENT" ? 127 : 126);
    });
    child.on("exit", (code, signal) => {
      resolve(signal ? 128 + (os.constants.signals[signal] ?? 0) : (code ?? 1));
    });
  });
}

async function main() {
  const [shimDir, name, ...args] = process.argv.slice(2);
  if (!shimDir || !name) return finish(126, "Kafka SRE write gate: block: the shim was started without its directory and name, so the command was not run.");
  const result = await gateArgv([name, ...args], {
    configFile: process.env.KAFKA_SRE_CONFIG || path.join(root, "config", "clusters.json"),
    auditDir: resolveAuditDir({ env: process.env, root }),
  });
  if (!result.run) {
    return finish(126, result.source === "verifier" ? `Kafka SRE verifier: block: ${result.reason}` : `Kafka SRE write gate: ${result.word}: ${result.reason}`);
  }
  const real = await findReal(name, process.env.PATH, shimDir);
  if (!real) return finish(127, `Kafka SRE OpenCode shim: ${name} is not installed on this machine's PATH.`);
  return finish(await run(real, args));
}

try {
  await main();
} catch (error) {
  await finish(126, `Kafka SRE write gate: block: the gate could not decide, so the command was not run: ${error?.message || "unknown error"}`);
}
