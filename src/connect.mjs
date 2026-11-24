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
    const pending = execImpl(command, args, {
      timeout: timeoutMs,
      maxBuffer: 4 * 1024 * 1024,
      encoding: "utf8",
    });
    // Nobody is at a keyboard when a loop runs this. Close stdin so a script
    // that stops to ask something sees end-of-input and fails fast, instead of
    // waiting on a pipe that never closes until the timeout kills it.
    pending.child?.stdin?.end();
    const { stdout, stderr } = await pending;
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

// One cheap authenticated read: the API server's version. It answers for any
// signed-in user, touches no resource, and fails the way an unreachable
// cluster fails (refused, timed out, or a 403 from the front end).
async function probeReachable(environment, execImpl) {
  try {
    await execImpl("kubectl", [
      "--context", environment.kubeContext,
      "--request-timeout=10s",
      "get", "--raw", "/version",
    ], { timeout: 20_000, maxBuffer: 1024 * 1024, encoding: "utf8" });
    return { ok: true, reason: "" };
  } catch (error) {
    const text = String(error?.stderr || error?.message || error);
    // kubectl's own error can be a whole HTML error page. Keep the first line.
    return { ok: false, reason: text.trim().split("\n")[0].slice(0, 200) };
  }
}

// Before a loop reads an environment: if that environment has a connect
// command and the cluster does not answer, run the command, then look again.
// Environments without a connect command are left alone, with no extra call,
// so nothing changes for setups that never needed one.
//
// cache (a Map, optional) makes this happen once per environment per loop
// run instead of once per schedule.
export async function ensureReachable(environment, options = {}) {
  const { cache, execImpl = execFileAsync, connectExecImpl = execFileAsync } = options;
  if (!environment?.connect) return { checked: false, reachable: null, connected: false, reason: "" };
  if (cache?.has(environment.name)) return cache.get(environment.name);

  const attempt = (async () => {
    const first = await probeReachable(environment, execImpl);
    if (first.ok) return { checked: true, reachable: true, connected: false, reason: "" };

    const ran = await runConnect(environment, connectExecImpl);
    if (!ran.ok) {
      const why = (ran.stderr || ran.stdout || "no output").trim().split("\n").pop().slice(0, 200);
      // Keep why the probe failed too. Without it a log line says only that the
      // connect command broke, and the original reason the cluster stopped
      // answering is gone.
      return {
        checked: true,
        reachable: false,
        connected: false,
        reason: `${first.reason || "no answer"}; the connect command then failed: ${why}`,
      };
    }
    const second = await probeReachable(environment, execImpl);
    return second.ok
      ? { checked: true, reachable: true, connected: true, reason: "" }
      : { checked: true, reachable: false, connected: true, reason: `still unreachable after connect: ${second.reason}` };
  })();

  cache?.set(environment.name, attempt);
  return attempt;
}
