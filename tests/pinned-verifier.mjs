// Starts the real pinned verifier on loopback, the way the pinned-service test
// in verifier.test.mjs does. It is a helper, not a test. A verifier that does
// not start rejects, so the caller fails. Nothing here skips.

import { spawn } from "node:child_process";
import { VERIFIER_COMMIT } from "../src/verifier.mjs";

const START_TIMEOUT_MS = 150000;

// Resolves to { url, stop(), stderr() }. stop() ends the whole process group.
// extraArgs are more service arguments, for example the risk judge flags.
// options.commit starts that commit instead of the configured pin. The host
// and port stay as they are here: loopback, any free port.
export function startPinnedVerifier(extraArgs = [], options = {}) {
  const commit = options.commit ?? VERIFIER_COMMIT;
  const child = spawn("uvx", [
    "--from",
    `git+https://github.com/aywengo/kafka-sre-verifier-mcp@${commit}`,
    "kafka-sre-verifier-mcp",
    "--transport",
    "http",
    "--host",
    "127.0.0.1",
    "--port",
    "0",
    ...extraArgs,
  ], {
    detached: true,
    stdio: ["ignore", "ignore", "pipe"],
    env: { ...process.env, GIT_TERMINAL_PROMPT: "0" },
  });
  let stderr = "";
  let settled = false;
  const stop = () => {
    try { process.kill(-child.pid, "SIGTERM"); } catch { child.kill("SIGTERM"); }
  };
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      stop();
      reject(new Error(`pinned verifier did not listen\n${stderr.slice(-2000)}`));
    }, START_TIMEOUT_MS);
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", (chunk) => {
      // Keep reading after the listen line so the pipe never fills. Keep the tail.
      stderr = (stderr + chunk).slice(-16000);
      if (settled) return;
      const line = stderr.split("\n").find((item) => item.includes('"event":"listening"'));
      const found = line && /"port":(\d+)/.exec(line);
      if (!found) return;
      settled = true;
      clearTimeout(timer);
      resolve({ url: `http://127.0.0.1:${Number(found[1])}`, stop, stderr: () => stderr });
    });
    child.on("error", (error) => {
      clearTimeout(timer);
      reject(error);
    });
    child.on("exit", (code) => {
      if (settled) return;
      clearTimeout(timer);
      reject(new Error(`pinned verifier exited ${code}\n${stderr.slice(-2000)}`));
    });
  });
}
