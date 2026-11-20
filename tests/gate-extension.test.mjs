import assert from "node:assert/strict";
import test from "node:test";
import writeGate from "../.pi/extensions/write-gate.js";

function load() {
  const handlers = {};
  writeGate({
    on(name, fn) { handlers[name] = fn; },
  });
  return handlers;
}

test("the Pi gate blocks kubectl delete and register_schema", async () => {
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

test("a confirmed write still cannot read a secret", async () => {
  const previous = process.env.KAFKA_SRE_ALLOW_WRITES;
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
    if (previous === undefined) delete process.env.KAFKA_SRE_ALLOW_WRITES;
    else process.env.KAFKA_SRE_ALLOW_WRITES = previous;
  }
});
