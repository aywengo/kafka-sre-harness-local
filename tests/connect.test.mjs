import assert from "node:assert/strict";
import test from "node:test";
import { ensureReachable, runConnect } from "../src/connect.mjs";

test("runConnect runs the configured command as argv, never a shell string", async () => {
  const calls = [];
  const result = await runConnect(
    {
      name: "stg",
      connect: { command: "/opt/activate-connection/activate_connection.sh", args: ["-project", "stg-example-123456"], timeoutMs: 1000 },
    },
    async (command, args, options) => {
      calls.push({ command, args, options });
      return { stdout: "Tunnel established.\n", stderr: "" };
    },
  );
  assert.equal(result.ok, true);
  assert.equal(result.stdout, "Tunnel established.\n");
  assert.equal(calls.length, 1);
  assert.equal(calls[0].command, "/opt/activate-connection/activate_connection.sh");
  assert.deepEqual(calls[0].args, ["-project", "stg-example-123456"]);
  assert.equal(calls[0].options.timeout, 1000);
});

test("runConnect reports a failure without throwing", async () => {
  const result = await runConnect(
    { name: "stg", connect: { command: "/bin/false", args: [], timeoutMs: 1000 } },
    async () => {
      const error = new Error("Command failed");
      error.stdout = "partial output\n";
      error.stderr = "bastion unreachable\n";
      throw error;
    },
  );
  assert.equal(result.ok, false);
  assert.equal(result.stdout, "partial output\n");
  assert.equal(result.stderr, "bastion unreachable\n");
});

test("runConnect refuses an environment with no connect configured", async () => {
  await assert.rejects(
    () => runConnect({ name: "demo", connect: null }),
    /no connect command configured/,
  );
});

const STG = {
  name: "stg",
  kubeContext: "stg-ctx",
  connect: { command: "/opt/activate.sh", args: ["-project", "stg-example"], timeoutMs: 1000 },
};

// A kubectl stub that answers per a script of outcomes, and records every call.
function harness(probeOutcomes, connectOutcome = "ok") {
  const calls = [];
  const probes = [...probeOutcomes];
  return {
    calls,
    execImpl: async (command, args) => {
      calls.push(["probe", command, ...args]);
      if (probes.shift() === "up") return { stdout: "{}", stderr: "" };
      const error = new Error("Command failed");
      error.stderr = "Error 403 (Forbidden)!!1\nsecond line\n";
      throw error;
    },
    connectExecImpl: async (command, args) => {
      calls.push(["connect", command, ...args]);
      if (connectOutcome === "ok") return { stdout: "tunnel up\n", stderr: "" };
      const error = new Error("Command failed");
      error.stderr = "login required\n";
      throw error;
    },
  };
}

test("ensureReachable does nothing for an environment with no connect command", async () => {
  const h = harness([]);
  const result = await ensureReachable({ name: "demo", kubeContext: "kind" }, h);
  assert.equal(result.checked, false);
  assert.deepEqual(h.calls, [], "no probe and no connect, so setups without one are untouched");
});

test("ensureReachable leaves a cluster that answers alone", async () => {
  const h = harness(["up"]);
  const result = await ensureReachable(STG, h);
  assert.deepEqual([result.reachable, result.connected], [true, false]);
  assert.deepEqual(h.calls.map((call) => call[0]), ["probe"]);
});

test("ensureReachable probes with a read-only get of /version, with a timeout", async () => {
  const h = harness(["up"]);
  await ensureReachable(STG, h);
  const [, command, ...args] = h.calls[0];
  assert.equal(command, "kubectl");
  assert.deepEqual(args, ["--context", "stg-ctx", "--request-timeout=10s", "get", "--raw", "/version"]);
});

test("ensureReachable runs connect when the cluster does not answer, then looks again", async () => {
  const h = harness(["down", "up"]);
  const result = await ensureReachable(STG, h);
  assert.deepEqual([result.reachable, result.connected], [true, true]);
  assert.deepEqual(h.calls.map((call) => call[0]), ["probe", "connect", "probe"]);
  assert.deepEqual(h.calls[1].slice(1), ["/opt/activate.sh", "-project", "stg-example"]);
});

test("ensureReachable reports a failed connect command without a second probe", async () => {
  const h = harness(["down"], "fail");
  const result = await ensureReachable(STG, h);
  assert.equal(result.reachable, false);
  assert.match(result.reason, /connect command then failed: login required/);
  assert.match(result.reason, /^Error 403 \(Forbidden\)!!1;/, "the probe's own reason is kept, not just the connect failure");
  assert.deepEqual(h.calls.map((call) => call[0]), ["probe", "connect"]);
});

test("ensureReachable reports a cluster that is still down after connect, keeping one line of the error", async () => {
  const h = harness(["down", "down"]);
  const result = await ensureReachable(STG, h);
  assert.equal(result.reachable, false);
  assert.match(result.reason, /still unreachable after connect: Error 403 \(Forbidden\)!!1$/);
});

test("ensureReachable connects an environment once per cache, however many schedules ask", async () => {
  const h = harness(["down", "up"]);
  const cache = new Map();
  const results = await Promise.all([
    ensureReachable(STG, { ...h, cache }),
    ensureReachable(STG, { ...h, cache }),
    ensureReachable(STG, { ...h, cache }),
  ]);
  assert.equal(results.every((result) => result.reachable), true);
  assert.equal(h.calls.filter((call) => call[0] === "connect").length, 1);
  assert.equal(h.calls.filter((call) => call[0] === "probe").length, 2);
});

test("runConnect closes the script's stdin so an unattended prompt cannot hang it", async () => {
  let ended = false;
  const pending = Promise.resolve({ stdout: "", stderr: "" });
  pending.child = { stdin: { end: () => { ended = true; } } };
  const result = await runConnect(STG, () => pending);
  assert.equal(result.ok, true);
  assert.equal(ended, true);
});
