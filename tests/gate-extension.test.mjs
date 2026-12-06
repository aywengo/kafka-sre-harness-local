import assert from "node:assert/strict";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import writeGate from "../.pi/extensions/write-gate.js";

// The clock is injected, so the evidence below (dated the day before) never goes stale.
const NOW = new Date("2026-12-02T00:00:00Z");

function load() {
  const handlers = {};
  writeGate({
    on(name, fn) { handlers[name] = fn; },
  }, { now: NOW });
  return handlers;
}

async function configWith(environments) {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-env-"));
  const file = path.join(dir, "clusters.json");
  await writeFile(file, JSON.stringify({ environments }), "utf8");
  return file;
}

const OWNED = { verifiedAt: "2026-12-01", gitopsManaged: false };

test("the Pi write gate honors environment trust and ownership evidence", async (t) => {
  const saved = process.env.KAFKA_SRE_CONFIG;
  process.env.KAFKA_SRE_CONFIG = "/tmp/kafka-sre-missing-environments.json";

  try {
    await t.test("delete and register stay blocked without a config file, even with a UI that confirms", async () => {
      const handlers = load();
      const deleted = await handlers.tool_call(
        { toolName: "bash", input: { command: "kubectl delete kafka demo" } },
        { hasUI: true, ui: { confirm: async () => true } },
      );
      assert.equal(deleted.block, true);
      assert.match(deleted.reason, /ownership evidence/i);
      const registered = await handlers.tool_call(
        { toolName: "mcp__schema_registry__register_schema", input: {} },
        { hasUI: true, ui: { confirm: async () => true } },
      );
      assert.equal(registered.block, true);
      const read = await handlers.tool_call({ toolName: "bash", input: { command: "kubectl get pods" } }, { hasUI: false });
      assert.equal(read, undefined);
    });

    await t.test("a secret is blocked even with a UI that confirms", async () => {
      const handlers = load();
      const secret = await handlers.tool_call(
        { toolName: "bash", input: { command: "kubectl get secret demo-user" } },
        { hasUI: true, ui: { confirm: async () => true } },
      );
      assert.equal(secret.block, true);
    });

    await t.test("allow-all runs a write, asks about a destructive call, and read-only refuses both", async () => {
      process.env.KAFKA_SRE_CONFIG = await configWith([
        { name: "lab", trust: "allow-all", kubeContext: "kind-lab", namespace: "kafka", mcp: ["schema-registry-lab"], ownership: OWNED },
        { name: "prod", trust: "read-only", kubeContext: "prod", namespace: "kafka", ownership: OWNED },
      ]);
      const handlers = load();
      const written = await handlers.tool_call(
        { toolName: "bash", input: { command: "kubectl --context kind-lab -n kafka annotate pod lab-broker-0 a=b" } },
        { hasUI: false },
      );
      assert.equal(written, undefined);

      const asked = [];
      const confirm = (answer) => ({ hasUI: true, ui: { confirm: async (title, reason) => { asked.push([title, reason]); return answer; } } });
      const destructive = { toolName: "bash", input: { command: "kubectl --context kind-lab -n kafka delete pod lab-broker-0" } };
      assert.equal(await handlers.tool_call(destructive, confirm(true)), undefined, "the operator approved");
      assert.equal(asked.length, 1);
      assert.match(asked[0][0], /lab/);
      assert.match(asked[0][1], /approval for each call/);
      const declined = await handlers.tool_call(destructive, confirm(false));
      assert.equal(declined.block, true);
      assert.match(declined.reason, /operator/);
      const noUi = await handlers.tool_call(destructive, { hasUI: false });
      assert.equal(noUi.block, true, "with no UI there is nobody to ask");
      assert.match(noUi.reason, /approval for each call/);

      const tool = { toolName: "mcp__schema_registry_lab__delete_subject", input: { subject: "orders-value" } };
      assert.equal(await handlers.tool_call(tool, confirm(true)), undefined);
      assert.equal((await handlers.tool_call(tool, { hasUI: false })).block, true);

      const denied = await handlers.tool_call(
        { toolName: "bash", input: { command: "kubectl --context prod -n kafka delete pod payments-broker-0" } },
        confirm(true),
      );
      assert.equal(denied.block, true);
      assert.match(denied.reason, /read-only/);
      assert.equal(asked.length, 3, "a refusal never asks");
      const secret = await handlers.tool_call(
        { toolName: "bash", input: { command: "kubectl --context kind-lab get secret lab-user" } },
        { hasUI: false },
      );
      assert.equal(secret.block, true);
    });

    await t.test("ask puts a write to the operator, and a redirect, a hold and a block refuse without asking", async () => {
      process.env.KAFKA_SRE_CONFIG = await configWith([
        { name: "demo", trust: "ask", kubeContext: "kind-strimzi", namespace: "kafka", ownership: { verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController: "argocd" } },
        { name: "old", trust: "allow-all", kubeContext: "kind-old", namespace: "kafka", ownership: { verifiedAt: "2026-01-01", gitopsManaged: false } },
      ]);
      const handlers = load();
      let asked = 0;
      const ctx = { hasUI: true, ui: { confirm: async () => { asked += 1; return true; } } };
      const call = (command) => handlers.tool_call({ toolName: "bash", input: { command } }, ctx);

      assert.equal(await call("kubectl --context kind-strimzi -n kafka annotate pod x a=b"), undefined);
      assert.equal(asked, 1);
      const redirect = await call("kubectl --context kind-strimzi -n kafka patch kafka demo --type merge -p {}");
      assert.equal(redirect.block, true);
      assert.match(redirect.reason, /pull request in the GitOps repository reconciled by argocd/);
      const hold = await call("kubectl --context kind-old -n kafka annotate pod x a=b");
      assert.equal(hold.block, true);
      assert.match(hold.reason, /stale/);
      const block = await call("kubectl --context kind-strimzi -n kafka get secret x");
      assert.equal(block.block, true);
      assert.equal(asked, 1, "only the ask was put to the operator");
    });

    await t.test("the tool input reaches the gate, and the user's own bash goes through it too", async () => {
      process.env.KAFKA_SRE_CONFIG = await configWith([
        { name: "lab", trust: "allow-all", kubeContext: "kind-lab", namespace: "kafka", mcp: ["schema-registry-lab"], ownership: OWNED },
      ]);
      const handlers = load();
      const ctx = { hasUI: false };
      const call = (input) => handlers.tool_call({ toolName: "mcp__schema_registry_lab__get_schema", input }, ctx);
      assert.equal(await call({ subject: "orders-value" }), undefined);
      assert.equal((await call({ password: "EXAMPLE" })).block, true);
      assert.equal((await call({ subject: "orders-value; echo done" })).block, true);

      // A shell call whose command is not text cannot be gated, so it is refused, not let through.
      for (const toolName of ["bash", "powershell"]) {
        for (const input of [{ command: 42 }, { command: ["kubectl", "delete"] }, {}, undefined, null]) {
          const refused = await handlers.tool_call({ toolName, input }, ctx);
          assert.equal(refused?.block, true, `${toolName} ${JSON.stringify(input)}`);
          assert.match(refused.reason, /could not be read/);
        }
      }
      assert.equal(await handlers.tool_call({ toolName: "read", input: { path: "x" } }, ctx), undefined, "other tools are not the gate's");

      const userBash = (command) => handlers.user_bash({ command }, ctx);
      assert.equal(await userBash("kubectl --context kind-lab -n kafka get pods"), undefined);
      const refused = await userBash("kubectl --context kind-lab -n kafka delete pod x");
      assert.equal(refused.result.cancelled, true);
      assert.equal(refused.result.exitCode, 126);
    });

    await t.test("an environment file with a bad ownership block refuses everything", async () => {
      process.env.KAFKA_SRE_CONFIG = await configWith([{ name: "x", kubeContext: "c", ownership: { verifiedAt: "2026-12-01" } }]);
      const handlers = load();
      const refused = await handlers.tool_call({ toolName: "bash", input: { command: "kubectl get pods" } }, { hasUI: false });
      assert.equal(refused.block, true);
      assert.match(refused.reason, /ownership\.gitopsManaged/);
    });
  } finally {
    if (saved === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = saved;
  }
});
