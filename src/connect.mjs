import { execFile } from "node:child_process";
import { promisify } from "node:util";

const execFileAsync = promisify(execFile);

// Run the operator's own connectivity script for one environment (a bastion
// tunnel, an IAP port-forward, a VPN check, whatever their infra needs) and
// report what it printed. command/args come only from config/clusters.json,
// an operator-owned local file, and are passed to execFile as an argv array
// -- never through a shell, so nothing here is a shell command line, the
// same posture k8s.mjs keeps for kubectl. This is a local process on the
// operator's own machine; it has no access to Kubernetes Secrets or the
// cluster API beyond whatever that script itself does.
export async function runConnect(environment, execImpl = execFileAsync) {
  if (!environment?.connect) {
    throw new Error(`Environment ${environment?.name ?? "(unknown)"} has no connect command configured.`);
  }
  const { command, args, timeoutMs } = environment.connect;
  try {
    const { stdout, stderr } = await execImpl(command, args, {
      timeout: timeoutMs,
      maxBuffer: 4 * 1024 * 1024,
      encoding: "utf8",
    });
    return { ok: true, command, args, stdout: stdout ?? "", stderr: stderr ?? "" };
  } catch (error) {
    const timedOut = error?.killed && error?.signal;
    return {
      ok: false,
      command,
      args,
      stdout: error?.stdout ?? "",
      stderr: error?.stderr ?? (timedOut ? `Timed out after ${timeoutMs}ms.` : String(error?.message ?? error)),
    };
  }
}
