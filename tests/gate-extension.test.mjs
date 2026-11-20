import assert from "node:assert/strict";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import writeGate from "../.pi/extensions/write-gate.js";

function load() {
  const handlers = {};
  writeGate({
    on(name, fn) { handlers[name] = fn; },
  });
  return handlers;
}

test("the Pi write gate honors environment trust", async (t) => {
  const saved = {
    config: process.env.KAFKA_SRE_CONFIG,
    writes: process.env.KAFKA_SRE_ALLOW_WRITES,
  };
  process.env.KAFKA_SRE_CONFIG = "/tmp/kafka-sre-missing-environments.json";
  delete process.env.KAFKA_SRE_ALLOW_WRITES;

  try {
    await t.test("delete and register stay blocked without a config file", async () => {
      const handlers = load();
      const deleted = await handlers.tool_call(
        { toolName: "bash", input: { command: "kubectl delete kafka demo" } },
        { hasUI: false },
      );
      assert.equal(deleted.block, true);
      const registered = await handlers.tool_call(
        { toolName: "mcp__schema_registry__register_schema", input: {} },
        { hasUI: true, ui: { confirm: async () => true } },
      );
      assert.equal(registered.block, true);
    });

    await t.test("a confirmed write still cannot read a secret", async () => {
      process.env.KAFKA_SRE_ALLOW_WRITES = "1";
      try {
        const handlers = load();
        const secret = await handlers.tool_call(
          { toolName: "bash", input: { command: "kubectl get secret demo-user" } },
          { hasUI: true, ui: { confirm: async () => true } },
        );
        assert.equal(secret.block, true);
        const allowed = await handlers.tool_call(
          { toolName: "bash", input: { command: "kubectl delete pod demo-broker-0" } },
          { hasUI: true, ui: { confirm: async () => true } },
        );
        assert.equal(allowed, undefined);
      } finally {
        delete process.env.KAFKA_SRE_ALLOW_WRITES;
      }
    });

    await t.test("allow-all runs the delete and read-only does not", async () => {
      const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-env-"));
      const file = path.join(dir, "clusters.json");
      await writeFile(file, JSON.stringify({
        environments: [
          { name: "lab", trust: "allow-all", kubeContext: "kind-lab", namespace: "kafka" },
          { name: "prod", trust: "read-only", kubeContext: "prod", namespace: "kafka" },
        ],
      }), "utf8");
      process.env.KAFKA_SRE_CONFIG = file;
      const handlers = load();
      const allowed = await handlers.tool_call(
        { toolName: "bash", input: { command: "kubectl --context kind-lab -n kafka delete pod lab-broker-0" } },
        { hasUI: false },
      );
      assert.equal(allowed, undefined);
      const denied = await handlers.tool_call(
        { toolName: "bash", input: { command: "kubectl --context prod -n kafka delete pod payments-broker-0" } },
        { hasUI: true, ui: { confirm: async () => true } },
      );
      assert.equal(denied.block, true);
      assert.match(denied.reason, /read-only/);
      const secret = await handlers.tool_call(
        { toolName: "bash", input: { command: "kubectl --context kind-lab get secret lab-user" } },
        { hasUI: false },
      );
      assert.equal(secret.block, true);
    });
  } finally {
    if (saved.config === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = saved.config;
    if (saved.writes === undefined) delete process.env.KAFKA_SRE_ALLOW_WRITES;
    else process.env.KAFKA_SRE_ALLOW_WRITES = saved.writes;
  }
});
