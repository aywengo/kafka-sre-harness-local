import assert from "node:assert/strict";
import test from "node:test";
import { runConnect } from "../src/connect.mjs";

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
