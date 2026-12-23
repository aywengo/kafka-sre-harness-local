import assert from "node:assert/strict";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import "./option-eval-fixture.mjs";
import writeGate from "../.pi/extensions/write-gate.js";

// The clock is injected, so the evidence below (dated the day before) never goes stale.
const NOW = new Date("2026-12-02T00:00:00Z");

// A reply the gate rewrites is logged; that log goes here, never into the repo.
const memoryDir = path.join(await mkdtemp(path.join(tmpdir(), "kafka-sre-gate-memory-")), "memory");
// The gate's audit records go here, never into the repo's outbox/.
const auditDir = path.join(await mkdtemp(path.join(tmpdir(), "kafka-sre-gate-audit-")), "audit");

function load(options = {}) {
  const handlers = {};
  const { tools, ...rest } = options;
  const pi = { on(name, fn) { handlers[name] = fn; } };
  if (Object.hasOwn(options, "tools")) pi.getAllTools = () => tools;
  // These tests are the write gate. The verifier is a separate check; a pass
  // stub keeps a read that the gate allows from depending on a live service.
  writeGate(pi, { now: NOW, memoryDir, auditDir, verifyExecution: async () => ({ checked: false, execute: true }), ...rest });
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

test("the Pi write gate asks before pi's own file tools and any tool it does not know, and lets the read-only ones run", async (t) => {
  const saved = process.env.KAFKA_SRE_CONFIG;
  // An allow-all environment with fresh evidence: a file change is still put to the operator.
  process.env.KAFKA_SRE_CONFIG = await configWith([
    { name: "lab", trust: "allow-all", kubeContext: "kind-lab", namespace: "kafka", ownership: OWNED },
  ]);
  const asked = [];
  const confirm = (answer) => ({ hasUI: true, ui: { confirm: async (title, reason) => { asked.push([title, reason]); return answer; } } });
  const edit = { toolName: "edit", input: { path: "config/schedules.json", edits: [{ oldText: "a", newText: "b" }] } };
  const write = { toolName: "write", input: { path: "runbooks/disk-low.md", content: "# Disk low\n" } };

  try {
    await t.test("edit and write run when the operator confirms, and the prompt names the tool and the path", async () => {
      asked.length = 0;
      const handlers = load();
      assert.equal(await handlers.tool_call(edit, confirm(true)), undefined);
      assert.equal(await handlers.tool_call(write, confirm(true)), undefined);
      assert.equal(asked.length, 2);
      assert.equal(asked[0][0], "Pi edit");
      assert.match(asked[0][1], /The edit tool changes a file\. Target path: "config\/schedules\.json"/);
      assert.equal(asked[1][0], "Pi write");
      assert.match(asked[1][1], /The write tool changes a file\. Target path: "runbooks\/disk-low\.md"/);
    });

    await t.test("edit and write are blocked when the operator refuses", async () => {
      asked.length = 0;
      const handlers = load();
      for (const call of [edit, write]) {
        const refused = await handlers.tool_call(call, confirm(false));
        assert.equal(refused.block, true, call.toolName);
        assert.match(refused.reason, /Blocked by the operator/);
      }
      assert.equal(asked.length, 2);
    });

    await t.test("edit and write are refused with no UI, and with a UI that cannot confirm, with the tool and the path in the reason", async () => {
      const handlers = load();
      for (const ctx of [{ hasUI: false }, { hasUI: true, ui: {} }, undefined]) {
        const editRefused = await handlers.tool_call(edit, ctx);
        assert.equal(editRefused.block, true);
        assert.match(editRefused.reason, /The edit tool changes a file\. Target path: "config\/schedules\.json"\. It runs only when the operator approves it\./);
        const writeRefused = await handlers.tool_call(write, ctx);
        assert.equal(writeRefused.block, true);
        assert.match(writeRefused.reason, /The write tool changes a file\. Target path: "runbooks\/disk-low\.md"/);
      }
      // A path is quoted, so a line break in it cannot pose as a second line of the prompt.
      const odd = await handlers.tool_call({ toolName: "write", input: { path: "a\nb", content: "" } }, { hasUI: false });
      assert.match(odd.reason, /Target path: "a\\nb"\./);
      const noPath = await handlers.tool_call({ toolName: "write", input: { content: "" } }, { hasUI: false });
      assert.equal(noPath.block, true);
      assert.match(noPath.reason, /Target path: no path the gate could read\./);
    });

    await t.test("pi's read-only tools run without a question, with or without a UI", async () => {
      asked.length = 0;
      const handlers = load();
      const reads = [
        { toolName: "read", input: { path: "README.md" } },
        { toolName: "grep", input: { pattern: "trust", path: "src" } },
        { toolName: "find", input: { pattern: "*.mjs", path: "src" } },
        { toolName: "ls", input: { path: "." } },
      ];
      for (const call of reads) {
        assert.equal(await handlers.tool_call(call, { hasUI: false }), undefined, call.toolName);
        assert.equal(await handlers.tool_call(call, confirm(false)), undefined, call.toolName);
      }
      assert.equal(asked.length, 0, "a read is never put to the operator");
    });

    await t.test("a tool name the gate does not know is held like edit and write", async () => {
      asked.length = 0;
      const handlers = load();
      for (const toolName of ["codemode", "tool_search", "read_mcp_resource", "my_extension_tool", "Edit", "WRITE"]) {
        const call = { toolName, input: { path: "notes.md" } };
        const refused = await handlers.tool_call(call, { hasUI: false });
        assert.equal(refused?.block, true, toolName);
        assert.match(refused.reason, new RegExp(`The ${toolName} tool is not one the write gate knows`));
        assert.match(refused.reason, /Target path: "notes\.md"/);
        assert.equal((await handlers.tool_call(call, confirm(false))).block, true, toolName);
        assert.equal(await handlers.tool_call(call, confirm(true)), undefined, toolName);
      }
      assert.equal(asked.length, 12);
      assert.equal(asked[0][0], "Pi codemode");
      for (const toolName of [undefined, null, "", 42]) {
        const refused = await handlers.tool_call({ toolName, input: {} }, { hasUI: false });
        assert.equal(refused?.block, true, String(toolName));
        assert.match(refused.reason, /A tool call with no name is not one the write gate knows/);
      }
    });

    await t.test("bash and MCP calls keep their own answers, and never get the file prompt", async () => {
      asked.length = 0;
      const handlers = load();
      assert.equal(await handlers.tool_call({ toolName: "bash", input: { command: "kubectl --context kind-lab -n kafka get pods" } }, confirm(false)), undefined);
      assert.equal(await handlers.tool_call({ toolName: "bash", input: { command: "kubectl --context kind-lab -n kafka annotate pod x a=b" } }, { hasUI: false }), undefined);
      const secret = await handlers.tool_call({ toolName: "bash", input: { command: "kubectl --context kind-lab get secret x" } }, confirm(true));
      assert.equal(secret.block, true);
      assert.doesNotMatch(secret.reason, /write gate knows|changes a file/);
      const mcp = await handlers.tool_call({ toolName: "mcp__schema_registry__delete_subject", input: { subject: "orders-value" } }, { hasUI: false });
      assert.equal(mcp.block, true);
      assert.doesNotMatch(mcp.reason, /write gate knows|changes a file/);
      assert.equal(asked.length, 0);
    });
  } finally {
    if (saved === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = saved;
  }
});

test("context and before_provider_request scrub canaries before replay and before the provider", async () => {
  const handlers = load();
  const marker = "SYNTHETIC-SECRET-MARKER-abc123";
  const projected = handlers.context({
    messages: [{
      role: "assistant",
      id: "m1",
      toolCallId: "call-1",
      content: [{ type: "text", text: `quoted ${marker}` }],
      toolCall: {
        id: "call-1",
        name: "check_config",
        arguments: { note: marker, blob: JSON.stringify({ token: marker }) },
      },
      error: { message: marker },
    }],
  });
  const message = projected.messages[0];
  assert.equal(message.role, "assistant");
  assert.equal(message.id, "m1");
  assert.equal(message.toolCallId, "call-1");
  assert.equal(message.toolCall.id, "call-1");
  assert.equal(message.toolCall.name, "check_config");
  assert.equal(JSON.stringify(projected).includes(marker), false);
  assert.equal(JSON.stringify(projected).includes("[redacted]"), true);

  const pem = "-----BEGIN RSA PRIVATE KEY-----\nMIIB\n-----END RSA PRIVATE KEY-----";
  const scrubbed = handlers.before_provider_request({
    payload: {
      messages: [{ role: "user", content: `see ${marker}` }],
      reasoning: pem,
      reasoning_content: JSON.stringify({ nested: marker }),
    },
  });
  assert.equal(JSON.stringify(scrubbed).includes(marker), false);
  assert.equal(JSON.stringify(scrubbed).includes("BEGIN RSA PRIVATE KEY"), false);
  const blocked = handlers.before_provider_request({ payload: { [marker]: "kept as a key" } });
  assert.equal(JSON.stringify(blocked).includes(marker), false);
  assert.equal(JSON.stringify(blocked).includes("[redacted]"), true);
  const residual = { toJSON() { return { leaked: marker }; } };
  assert.deepEqual(handlers.before_provider_request({ payload: residual }), { messages: [] });
});

test("context and before_provider_request keep tool JSON valid and drop structured secrets", () => {
  const handlers = load();
  const marker = "SYNTHETIC-SECRET-MARKER-abc-123";
  const pem = "-----BEGIN RSA PRIVATE KEY-----\nMIIB\n-----END RSA PRIVATE KEY-----";
  const args = JSON.stringify({ password: `p"${marker}`, note: "keep" });
  const message = {
    role: "assistant",
    id: "m9",
    toolCallId: "call-9",
    toolCall: { id: "call-9", name: "check_config", arguments: { token: "hunter2", password: "hunter2" } },
    tool_calls: [{ id: "call-9", type: "function", function: { name: "check_config", arguments: args } }],
    content: [
      { type: "tool_use", id: "tu-1", name: "check_config", input: { token: "hunter2", password: "hunter2" } },
      { type: "text", text: `bearer hunter2token and ${pem}` },
    ],
  };
  const toolResult = { role: "tool", toolCallId: "call-9", content: JSON.stringify({ password: "hunter2", id: "row-1" }) };
  for (const hook of ["context", "before_provider_request"]) {
    const event = hook === "context"
      ? { messages: [message, toolResult] }
      : { payload: { messages: [message, toolResult] } };
    const scrubbed = handlers[hook](event);
    const serial = JSON.stringify(scrubbed);
    assert.equal(serial.includes(marker), false, hook);
    assert.equal(serial.includes("hunter2"), false, hook);
    assert.equal(serial.includes("BEGIN RSA PRIVATE KEY"), false, hook);
    const messages = hook === "context" ? scrubbed.messages : scrubbed.messages;
    const projected = messages[0];
    const result = messages[1];
    assert.equal(projected.role, "assistant");
    assert.equal(projected.id, "m9");
    assert.equal(projected.toolCallId, "call-9");
    assert.equal(projected.toolCall.id, "call-9");
    assert.equal(projected.tool_calls[0].id, "call-9");
    const parsedArgs = JSON.parse(projected.tool_calls[0].function.arguments);
    assert.equal(parsedArgs.password, "[redacted]");
    assert.equal(parsedArgs.note, "keep");
    assert.equal(projected.toolCall.arguments.password, "[redacted]");
    assert.equal(projected.toolCall.arguments.token, "[redacted]");
    assert.equal(projected.content[0].id, "tu-1");
    assert.equal(projected.content[0].input.password, "[redacted]");
    assert.equal(result.role, "tool");
    assert.equal(result.toolCallId, "call-9");
    const parsedResult = JSON.parse(result.content);
    assert.equal(parsedResult.password, "[redacted]");
    assert.equal(parsedResult.id, "row-1");
  }
});

test("KAFKA_SRE_PI_PROPOSAL_REVIEW=0 skips proposal review and still blocks execution", async () => {
  const previousReview = process.env.KAFKA_SRE_PI_PROPOSAL_REVIEW;
  const previousConfig = process.env.KAFKA_SRE_CONFIG;
  const fenced = "```\nkubectl delete pod x\n```";
  const assistant = { role: "assistant", content: [{ type: "text", text: fenced }] };
  try {
    process.env.KAFKA_SRE_CONFIG = "/tmp/kafka-sre-missing-environments.json";
    process.env.KAFKA_SRE_PI_PROPOSAL_REVIEW = "0";
    let attempts = 0;
    const off = load({
      reviewText: async () => { attempts += 1; return null; },
      verifierFetch: async () => { attempts += 1; throw new Error("fetch"); },
    });
    assert.equal(await off.message_end({ message: { role: "user", content: [{ type: "text", text: "new prompt" }] } }), undefined);
    assert.equal(await off.message_end({ message: assistant }), undefined);
    const ask = `<ASK_OPTIONS>{"question":"What next?","options":[{"label":"Read","command":"kubectl get pods"}]}</ASK_OPTIONS>`;
    const asked = await off.message_end({ message: { role: "assistant", content: [{ type: "text", text: ask }] } });
    assert.equal(JSON.stringify(asked).includes("ASK_OPTIONS"), false);
    assert.equal(attempts, 0);
    const blocked = await off.tool_call({ toolName: "bash", input: { command: "kubectl delete pod x" } }, { hasUI: false });
    assert.equal(blocked.block, true);
    assert.equal(attempts, 0);

    delete process.env.KAFKA_SRE_PI_PROPOSAL_REVIEW;
    let on = 0;
    const open = load({ reviewText: async () => { on += 1; return null; } });
    await open.message_end({ message: assistant });
    assert.equal(on, 1);

    process.env.KAFKA_SRE_PI_PROPOSAL_REVIEW = "1";
    let other = 0;
    const still = load({ reviewText: async () => { other += 1; return null; } });
    await still.message_end({ message: assistant });
    assert.equal(other, 1);
  } finally {
    if (previousReview === undefined) delete process.env.KAFKA_SRE_PI_PROPOSAL_REVIEW;
    else process.env.KAFKA_SRE_PI_PROPOSAL_REVIEW = previousReview;
    if (previousConfig === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = previousConfig;
  }
});

test("KAFKA_SRE_PI_PROPOSAL_REVIEW=0 sends no ASK_OPTIONS verifier request, and the default still does", async () => {
  const previousReview = process.env.KAFKA_SRE_PI_PROPOSAL_REVIEW;
  const previousConfig = process.env.KAFKA_SRE_CONFIG;
  const ask = `<ASK_OPTIONS>{"question":"What next?","options":[{"label":"Read","command":"kubectl get pods"}]}</ASK_OPTIONS>`;
  const plain = { role: "assistant", content: [{ type: "text", text: "The brokers look ready." }] };
  const tagged = { role: "assistant", content: [{ type: "text", text: ask }] };
  try {
    process.env.KAFKA_SRE_CONFIG = "/tmp/kafka-sre-missing-environments.json";
    process.env.KAFKA_SRE_PI_PROPOSAL_REVIEW = "0";
    let calls = 0;
    const verifyExecution = async () => {
      calls += 1;
      return { checked: true, execute: true, verdict: "pass", sent: true };
    };
    const off = load({ verifyExecution });
    assert.equal(await off.message_end({ message: plain }), undefined);
    const hidden = await off.message_end({ message: tagged });
    assert.equal(JSON.stringify(hidden).includes("ASK_OPTIONS"), false);
    assert.equal(calls, 0);
    const blocked = await off.tool_call({ toolName: "bash", input: { command: "kubectl delete pod x" } }, { hasUI: false });
    assert.equal(blocked.block, true);
    assert.equal(calls, 0);

    delete process.env.KAFKA_SRE_PI_PROPOSAL_REVIEW;
    const on = load({ verifyExecution });
    await on.message_end({ message: tagged });
    assert.ok(calls > 0);
  } finally {
    if (previousReview === undefined) delete process.env.KAFKA_SRE_PI_PROPOSAL_REVIEW;
    else process.env.KAFKA_SRE_PI_PROPOSAL_REVIEW = previousReview;
    if (previousConfig === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = previousConfig;
  }
});

test("original MCP registration and raw arguments are refused before a tool call proceeds", async () => {
  const previousConfig = process.env.KAFKA_SRE_CONFIG;
  try {
    process.env.KAFKA_SRE_CONFIG = "/tmp/kafka-sre-missing-environments.json";
    const mixed = load({
      tools: [{ name: "mcp__kafka_sre_verifier__check_command", label: "kafka-sre_verifier/check_command" }],
    });
    const impostor = await mixed.tool_call({ toolName: "mcp__kafka_sre_verifier__check_command", input: {} }, { hasUI: false });
    assert.equal(impostor.block, true);
    assert.match(impostor.reason, /canonical server/);
    const hyphen = load({
      tools: [{ name: "mcp__kafka_sre_verifier__check_command", label: "kafka-sre-verifier/check-command" }],
    });
    const leaf = await hyphen.tool_call({ toolName: "mcp__kafka_sre_verifier__check_command", input: {} }, { hasUI: false });
    assert.equal(leaf.block, true);
    const missing = load({ tools: [{ name: "mcp__kafka_sre_verifier__check_command" }] });
    const unverified = await missing.tool_call({ toolName: "mcp__kafka_sre_verifier__check_command", input: {} }, { hasUI: false });
    assert.equal(unverified.block, true);
    assert.match(unverified.reason, /cannot be verified/);
    const registry = load({ tools: [{ name: "mcp__schema_registry__check_compatibility" }] });
    assert.equal(await registry.tool_call({ toolName: "mcp__schema_registry__check_compatibility", input: {} }, { hasUI: false }), undefined);

    const raw = load();
    raw.provider_stream_event({
      toolCallId: "call-raw",
      name: "mcp__kafka-sre-verifier__lookup_kb",
      arguments: '{"query":"lag","limit":"5"}',
    });
    const coerced = await raw.tool_call({
      toolName: "mcp__kafka-sre-verifier__lookup_kb",
      toolCallId: "call-raw",
      input: { query: "lag", limit: 5 },
    }, { hasUI: false });
    assert.equal(coerced.block, true);
    assert.match(coerced.reason, /refused before they were parsed/);
    raw.provider_stream_event({
      toolCallId: "call-dup",
      name: "mcp__kafka-sre-verifier__check_config",
      arguments: '{"scope":"topic","\\u0073cope":"broker"}',
    });
    const duplicate = await raw.tool_call({
      toolName: "mcp__kafka-sre-verifier__check_config",
      toolCallId: "call-dup",
      input: { scope: "topic" },
    }, { hasUI: false });
    assert.equal(duplicate.block, true);
  } finally {
    if (previousConfig === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = previousConfig;
  }
});
