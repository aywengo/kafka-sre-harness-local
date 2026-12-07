#!/usr/bin/env node
// Starts the pinned kafka-sre-verifier-mcp on loopback with the harness's own
// private knowledge as its overlay: runbooks/ and the memory skills named in
// config/verifier.json, staged under .state/verifier-overlay/. The command always
// carries --audit-log, so the service writes its own audit records to stderr. When
// config/verifier.json has riskJudge.enabled, the optional judge flags are
// passed too. With the judge off, the command is the same as without it.
//
//   node scripts/verifier-start.mjs [--print] [--root <dir>]
//
// --print stages the overlay, prints the command it would run as one line of
// JSON ({"command":"uvx","args":[...]}), and exits 0 without starting anything.
// It still checks the config and KAFKA_SRE_VERIFIER_URL.
// --root <dir> names the repository root. The default is the repository this
// script lives in. Tests use it to point at a temp folder.
//
// The service runs with the root as its working directory, so the overlay path
// on the command line is relative. It binds loopback only, from the verifier URL.

import { spawn } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { loadVerifierConfig, stageOverlay, verifierLaunch } from "../src/verifier-overlay.mjs";

function usage(message) {
  process.stderr.write(`${message}\nUsage: node scripts/verifier-start.mjs [--print] [--root <dir>]\n`);
  process.exit(2);
}

let print = false;
let root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const argv = process.argv.slice(2);
for (let index = 0; index < argv.length; index += 1) {
  if (argv[index] === "--print") print = true;
  else if (argv[index] === "--root" && argv[index + 1]) root = path.resolve(argv[++index]);
  else usage(`Unknown argument: ${argv[index]}`);
}

let launch;
try {
  const config = await loadVerifierConfig(root);
  const staged = await stageOverlay(root, config.overlay);
  launch = verifierLaunch({ env: process.env, overlayDir: staged.dir, riskJudge: config.riskJudge });
  if (config.riskJudge.enabled) {
    process.stderr.write(`verifier risk judge: on, ${config.riskJudge.timeoutMs} ms budget, loopback endpoint from config/verifier.json\n`);
  }
  const skipped = staged.skipped ? `, ${staged.skipped} skipped` : "";
  process.stderr.write(staged.dir === null
    ? "verifier overlay: no runbooks or skills found, so lookups will answer that no knowledge base is loaded\n"
    : `verifier overlay: ${staged.files} files staged from runbooks/ and skills/ into ${staged.dir}${skipped}\n`);
} catch (error) {
  process.stderr.write(`verifier overlay: ${error.message}\n`);
  process.exit(1);
}

if (print) {
  process.stdout.write(`${JSON.stringify(launch)}\n`);
  process.exit(0);
}

const child = spawn(launch.command, launch.args, { cwd: root, stdio: "inherit" });
child.on("error", (error) => {
  process.stderr.write(error?.code === "ENOENT"
    ? "verifier: uvx was not found. Install uv (https://docs.astral.sh/uv/) and try again.\n"
    : "verifier: the service could not be started.\n");
  process.exit(1);
});
for (const signal of ["SIGINT", "SIGTERM"]) {
  process.on(signal, () => child.kill(signal));
}
child.on("exit", (code, signal) => {
  process.exit(code ?? (signal ? 128 : 1));
});
