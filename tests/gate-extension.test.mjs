import assert from "node:assert/strict";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";
import "./option-eval-fixture.mjs";
import writeGate, { VERIFIER_TOOL_DESCRIPTIONS } from "../.pi/extensions/write-gate.js";
import { schemaForToolName } from "../src/provider-argument-guard.mjs";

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
  const plainDb = "SYNTHETIC_PLAIN_DB_MARKER_1";
  const plainDbNested = "SYNTHETIC_PLAIN_DB_MARKER_2";
  const plainCookie = "SYNTHETIC_PLAIN_DB_MARKER_3";
  const residualDb = { toJSON() { return { dbpassword: plainDb, keep: "yes" }; } };
  const nestedDbMessage = {
    role: "tool",
    toolCallId: "call-tojson",
    content: { toJSON() { return { dbpassword: plainDbNested, keep: "yes" }; } },
  };
  const stringCookieMessage = {
    role: "tool",
    toolCallId: "call-tojson-str",
    content: { toJSON() { return JSON.stringify({ sessioncookie: plainCookie }); } },
  };
  const cleanMessage = { role: "user", content: "status ok" };
  assert.deepEqual(handlers.before_provider_request({ payload: residualDb }), { messages: [] });
  assert.deepEqual(handlers.before_provider_request({ payload: { messages: [nestedDbMessage, cleanMessage] } }), { messages: [] });
  assert.deepEqual(handlers.before_provider_request({ payload: { messages: [stringCookieMessage] } }), { messages: [] });
  const ctxResidual = handlers.context({ messages: [residualDb, nestedDbMessage, stringCookieMessage, cleanMessage] });
  const ctxSerial = JSON.stringify(ctxResidual);
  for (const secret of [plainDb, plainDbNested, plainCookie]) {
    assert.equal(ctxSerial.includes(secret), false, secret);
  }
  assert.deepEqual(ctxResidual.messages[0], { role: "user", content: "[redacted]" });
  assert.deepEqual(ctxResidual.messages[1], { role: "tool", content: "[redacted]" });
  assert.deepEqual(ctxResidual.messages[2], { role: "tool", content: "[redacted]" });
  assert.deepEqual(ctxResidual.messages[3], cleanMessage);

  // Stateful/flip-flopping toJSON (TOCTOU): clean on call 1, secret on call 2+ (and vice versa).
  // Both hooks must return a checked plain-data snapshot with no live toJSON method.
  const makeFlip = (markerText, secretFirst = false) => {
    let calls = 0;
    return {
      toJSON() {
        calls += 1;
        const leakNow = secretFirst ? calls === 1 : calls > 1;
        return leakNow ? { dbpassword: markerText } : { ok: "benign" };
      },
    };
  };
  const toctouTop = "SYNTHETIC_TOCTOU_TOP_1";
  const toctouNested = "SYNTHETIC_TOCTOU_NESTED_2";
  const toctouFirst = "SYNTHETIC_TOCTOU_FIRST_3";
  const bprFlipTop = handlers.before_provider_request({ payload: makeFlip(toctouTop, false) });
  assert.equal(typeof bprFlipTop.toJSON, "undefined");
  assert.equal(JSON.stringify(bprFlipTop).includes(toctouTop), false);
  assert.equal(JSON.stringify(bprFlipTop).includes(toctouTop), false);
  assert.deepEqual(bprFlipTop, { ok: "benign" });

  const bprFlipNested = handlers.before_provider_request({
    payload: { messages: [{ role: "tool", toolCallId: "t-flip", content: makeFlip(toctouNested, false) }, cleanMessage] },
  });
  assert.equal(typeof bprFlipNested.messages[0].content.toJSON, "undefined");
  assert.equal(JSON.stringify(bprFlipNested).includes(toctouNested), false);
  assert.equal(JSON.stringify(bprFlipNested).includes(toctouNested), false);
  assert.deepEqual(bprFlipNested.messages[0].content, { ok: "benign" });

  const bprSecretFirst = handlers.before_provider_request({ payload: makeFlip(toctouFirst, true) });
  assert.deepEqual(bprSecretFirst, { messages: [] });
  assert.equal(JSON.stringify(bprSecretFirst).includes(toctouFirst), false);

  const ctxFlip = handlers.context({
    messages: [
      makeFlip(toctouTop, false),
      { role: "tool", toolCallId: "t-flip-ctx", content: makeFlip(toctouNested, false) },
      { role: "tool", toolCallId: "t-flip-first", content: makeFlip(toctouFirst, true) },
      cleanMessage,
    ],
  });
  assert.equal(typeof ctxFlip.messages[0].toJSON, "undefined");
  assert.equal(typeof ctxFlip.messages[1].content.toJSON, "undefined");
  for (let round = 0; round < 3; round += 1) {
    const serial = JSON.stringify(ctxFlip);
    for (const secret of [toctouTop, toctouNested, toctouFirst]) {
      assert.equal(serial.includes(secret), false, `context round ${round} ${secret}`);
    }
  }
  assert.deepEqual(ctxFlip.messages[2], { role: "tool", content: "[redacted]" });
  assert.deepEqual(ctxFlip.messages[3], cleanMessage);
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

const SOURCE_INFO = { path: "builtin:mcp", source: "builtin", scope: "temporary", origin: "top-level" };

function piTool(leaf, { alias = "kafka-sre-verifier", parameters, description, label } = {}) {
  const normalized = alias.replace(/-/g, "_");
  const tool = {
    name: `mcp__${normalized}__${leaf}`,
    description: description ?? VERIFIER_TOOL_DESCRIPTIONS[leaf],
    parameters: parameters ?? structuredClone(schemaForToolName(leaf)),
    promptGuidelines: [],
    exposure: "direct",
    namespace: { name: `mcp__${normalized}`, aliases: [alias] },
    sourceInfo: { ...SOURCE_INFO },
  };
  if (label !== undefined) tool.label = label;
  return tool;
}

function openAi(calls) {
  return {
    type: "provider_stream_event",
    provider: "ollama",
    api: "openai-completions",
    model: "qwen",
    data: { choices: [{ delta: { tool_calls: calls } }] },
  };
}

function anthropicStart(index, id, name) {
  return {
    type: "provider_stream_event",
    provider: "anthropic",
    api: "anthropic-messages",
    model: "claude",
    data: { type: "content_block_start", index, content_block: { type: "tool_use", id, name } },
  };
}

function anthropicDelta(index, partial) {
  return {
    type: "provider_stream_event",
    provider: "anthropic",
    api: "anthropic-messages",
    model: "claude",
    data: { type: "content_block_delta", index, delta: { type: "input_json_delta", partial_json: partial } },
  };
}

test("Pi 1.7.0 getAllTools shape and provider_stream_event data gate verifier calls", async () => {
  const previousConfig = process.env.KAFKA_SRE_CONFIG;
  const lookupName = "mcp__kafka_sre_verifier__lookup_kb";
  const commandName = "mcp__kafka_sre_verifier__check_command";
  const configName = "mcp__kafka_sre_verifier__check_config";
  const lookupArgs = { api_version: "1", query: "lag" };
  const commandArgs = { api_version: "1", command: "kubectl get pods" };
  const lookupRaw = JSON.stringify(lookupArgs);
  const commandRaw = JSON.stringify(commandArgs);
  const quiet = { reviewText: async () => null };
  try {
    process.env.KAFKA_SRE_CONFIG = "/tmp/kafka-sre-missing-environments.json";

    const absent = load(quiet);
    absent.provider_stream_event(openAi([{ index: 0, id: "call-miss", function: { name: lookupName, arguments: lookupRaw } }]));
    const missing = await absent.tool_call({ toolName: lookupName, toolCallId: "call-miss", input: lookupArgs }, { hasUI: false });
    assert.equal(missing.block, true);
    assert.match(missing.reason, /cannot be verified/);

    const mixed = load({ ...quiet, tools: [piTool("lookup_kb", { alias: "kafka-sre_verifier" })] });
    mixed.provider_stream_event(openAi([{ index: 0, id: "call-mix", function: { name: lookupName, arguments: lookupRaw } }]));
    const mix = await mixed.tool_call({ toolName: lookupName, toolCallId: "call-mix", input: lookupArgs }, { hasUI: false });
    assert.equal(mix.block, true);
    assert.match(mix.reason, /canonical server/);

    const hyphenParameters = structuredClone(schemaForToolName("check_command"));
    hyphenParameters.title = "check-command input";
    const hyphen = load({
      ...quiet,
      tools: [piTool("check_command", {
        parameters: hyphenParameters,
        description: "MCP tool check-command from server kafka-sre-verifier",
      })],
    });
    hyphen.provider_stream_event(openAi([{ index: 0, id: "call-hyphen", function: { name: commandName, arguments: commandRaw } }]));
    const leaf = await hyphen.tool_call({ toolName: commandName, toolCallId: "call-hyphen", input: commandArgs }, { hasUI: false });
    assert.equal(leaf.block, true);
    assert.match(leaf.reason, /cannot be verified/);

    const registry = load({ ...quiet, tools: [{ name: "mcp__schema_registry__check_compatibility" }] });
    assert.equal(await registry.tool_call({ toolName: "mcp__schema_registry__check_compatibility", input: {} }, { hasUI: false }), undefined);

    const valid = load({ ...quiet, tools: [piTool("lookup_kb"), piTool("check_command"), piTool("check_config")] });
    valid.provider_stream_event(openAi([{ index: 0, id: "call-kb", function: { name: lookupName, arguments: lookupRaw.slice(0, 12) } }]));
    valid.provider_stream_event(openAi([{ index: 1, id: "call-cmd", function: { name: commandName, arguments: commandRaw.slice(0, 18) } }]));
    valid.provider_stream_event(openAi([{ index: 0, function: { arguments: lookupRaw.slice(12) } }]));
    valid.provider_stream_event(openAi([{ index: 1, function: { arguments: commandRaw.slice(18) } }]));
    await valid.message_end({ message: { role: "assistant", content: [] } });
    assert.equal(await valid.tool_call({ toolName: lookupName, toolCallId: "call-kb", input: lookupArgs }, { hasUI: false }), undefined);
    assert.equal(await valid.tool_call({ toolName: commandName, toolCallId: "call-cmd", input: commandArgs }, { hasUI: false }), undefined);

    const anthropic = load({ ...quiet, tools: [piTool("lookup_kb")] });
    anthropic.provider_stream_event(anthropicStart(0, "toolu_1", lookupName));
    anthropic.provider_stream_event(anthropicDelta(0, lookupRaw.slice(0, 10)));
    anthropic.provider_stream_event(anthropicDelta(0, lookupRaw.slice(10)));
    assert.equal(await anthropic.tool_call({ toolName: lookupName, toolCallId: "toolu_1", input: lookupArgs }, { hasUI: false }), undefined);

    const bad = load({ ...quiet, tools: [piTool("check_config"), piTool("lookup_kb")] });
    bad.provider_stream_event(openAi([{ index: 0, id: "call-dup", function: { name: configName, arguments: '{"scope":"topic","\\u0073cope":"broker"}' } }]));
    const duplicate = await bad.tool_call({ toolName: configName, toolCallId: "call-dup", input: { scope: "topic" } }, { hasUI: false });
    assert.equal(duplicate.block, true);
    assert.match(duplicate.reason, /refused before they were parsed/);
    bad.provider_stream_event(openAi([{ index: 1, id: "call-nested", function: { name: configName, arguments: '{"config":{"a":1,"a":2}}' } }]));
    const nested = await bad.tool_call({ toolName: configName, toolCallId: "call-nested", input: { config: { a: 1 } } }, { hasUI: false });
    assert.equal(nested.block, true);
    bad.provider_stream_event(openAi([{ index: 2, id: "call-limit", function: { name: lookupName, arguments: '{"api_version":"1","query":"lag","limit":"5"}' } }]));
    const coerced = await bad.tool_call({
      toolName: lookupName,
      toolCallId: "call-limit",
      input: { api_version: "1", query: "lag", limit: 5 },
    }, { hasUI: false });
    assert.equal(coerced.block, true);

    const quietGate = load({ ...quiet, tools: [piTool("lookup_kb")] });
    const noStream = await quietGate.tool_call({ toolName: lookupName, toolCallId: "call-none", input: lookupArgs }, { hasUI: false });
    assert.equal(noStream.block, true);
    assert.match(noStream.reason, /refused before they were parsed/);
    quietGate.provider_stream_event(openAi([{ index: 0, id: "call-ok", function: { name: lookupName, arguments: lookupRaw } }]));
    assert.equal(await quietGate.tool_call({ toolName: lookupName, toolCallId: "call-ok", input: lookupArgs }, { hasUI: false }), undefined);

    const poison = load({ ...quiet, tools: [piTool("lookup_kb")] });
    poison.provider_stream_event(openAi([{ index: 0, function: { name: lookupName, arguments: '{"query":"lag","limit":"5"}' } }]));
    const idless = await poison.tool_call({ toolName: lookupName, toolCallId: "call-later-verifier", input: lookupArgs }, { hasUI: false });
    assert.equal(idless.block, true);
    assert.equal(await poison.tool_call({ toolName: "bash", toolCallId: "call-pods", input: { command: "kubectl get pods" } }, { hasUI: false }), undefined);
    poison.provider_stream_event(openAi([{ index: 3, id: "call-fresh", function: { name: lookupName, arguments: lookupRaw } }]));
    assert.equal(await poison.tool_call({ toolName: lookupName, toolCallId: "call-fresh", input: lookupArgs }, { hasUI: false }), undefined);
    poison.turn_end();
    const cleared = await poison.tool_call({ toolName: lookupName, toolCallId: "call-fresh", input: lookupArgs }, { hasUI: false });
    assert.equal(cleared.block, true);
  } finally {
    if (previousConfig === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = previousConfig;
  }
});

test("the example config allows lookup_kb and check_command through the Pi write gate", async () => {
  const previousConfig = process.env.KAFKA_SRE_CONFIG;
  const example = path.join(path.dirname(fileURLToPath(import.meta.url)), "..", "config", "clusters.example.json");
  const lookupName = "mcp__kafka_sre_verifier__lookup_kb";
  const commandName = "mcp__kafka_sre_verifier__check_command";
  const lookupArgs = { api_version: "1", query: "lag" };
  const commandArgs = { api_version: "1", command: "kubectl get pods" };
  try {
    process.env.KAFKA_SRE_CONFIG = example;
    const handlers = load({
      tools: [piTool("lookup_kb"), piTool("check_command")],
      reviewText: async () => null,
    });
    handlers.provider_stream_event(openAi([{ index: 0, id: "ex-kb", function: { name: lookupName, arguments: JSON.stringify(lookupArgs) } }]));
    handlers.provider_stream_event(openAi([{ index: 1, id: "ex-cmd", function: { name: commandName, arguments: JSON.stringify(commandArgs) } }]));
    assert.equal(await handlers.tool_call({ toolName: lookupName, toolCallId: "ex-kb", input: lookupArgs }, { hasUI: false }), undefined);
    assert.equal(await handlers.tool_call({ toolName: commandName, toolCallId: "ex-cmd", input: commandArgs }, { hasUI: false }), undefined);
  } finally {
    if (previousConfig === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = previousConfig;
  }
});

test("context and before_provider_request scrub camelCase secrets and withhold incomplete JSON", () => {
  const handlers = load();
  const suffix = "SECRET-TAIL";
  const incomplete = `{"password":"p\\"${suffix}`;
  const message = {
    role: "assistant",
    id: "m-camel",
    toolCallId: "call-c",
    toolCall: {
      id: "call-c",
      name: "check_config",
      arguments: {
        dbPassword: "db-secret",
        accessToken: "access-secret",
        clientSecretValue: "client-secret",
        apiKey: "api-secret",
        authToken: "auth-secret",
        privateKey: "private-secret",
        clientSecret: "client-secret-2",
        refreshToken: "refresh-secret",
        sessionCookie: "cookie-secret",
        secretName: "visible-name",
        tokens: "not-a-secret",
      },
    },
    tool_calls: [{
      id: "call-c",
      type: "function",
      function: {
        name: "check_config",
        arguments: JSON.stringify({
          dbPassword: "db-secret",
          accessToken: "access-secret",
          clientSecretValue: "client-secret",
          keep: "yes",
        }),
      },
    }],
    content: [{
      type: "tool_use",
      id: "tu-c",
      name: "check_config",
      input: { dbPassword: "db-secret", accessToken: "access-secret", clientSecretValue: "client-secret" },
    }],
  };
  const toolResult = { role: "tool", toolCallId: "call-c", content: incomplete };
  for (const hook of ["context", "before_provider_request"]) {
    const event = hook === "context" ? { messages: [message, toolResult] } : { payload: { messages: [message, toolResult] } };
    const scrubbed = handlers[hook](event);
    const serial = JSON.stringify(scrubbed);
    for (const secret of ["db-secret", "access-secret", "client-secret", "api-secret", "auth-secret", "private-secret", "client-secret-2", "refresh-secret", "cookie-secret", suffix]) {
      assert.equal(serial.includes(secret), false, `${hook} ${secret}`);
    }
    const projected = scrubbed.messages[0];
    const args = projected.toolCall.arguments;
    assert.equal(args.dbPassword, "[redacted]", hook);
    assert.equal(args.accessToken, "[redacted]", hook);
    assert.equal(args.clientSecretValue, "[redacted]", hook);
    assert.equal(args.secretName, "visible-name", hook);
    assert.equal(args.tokens, "not-a-secret", hook);
    const parsed = JSON.parse(projected.tool_calls[0].function.arguments);
    assert.equal(parsed.dbPassword, "[redacted]", hook);
    assert.equal(parsed.accessToken, "[redacted]", hook);
    assert.equal(parsed.clientSecretValue, "[redacted]", hook);
    assert.equal(parsed.keep, "yes", hook);
    assert.equal(projected.content[0].input.dbPassword, "[redacted]", hook);
    assert.equal(projected.content[0].input.accessToken, "[redacted]", hook);
    assert.equal(projected.content[0].input.clientSecretValue, "[redacted]", hook);
    assert.equal(scrubbed.messages[1].content, "[redacted]", hook);
  }
});

test("provider_stream_event validates openai-responses, google, bedrock, and mistral shapes fail-closed", async () => {
  const previousConfig = process.env.KAFKA_SRE_CONFIG;
  const lookupName = "mcp__kafka_sre_verifier__lookup_kb";
  const commandName = "mcp__kafka_sre_verifier__check_command";
  const configName = "mcp__kafka_sre_verifier__check_config";
  const lookupArgs = { api_version: "1", query: "lag" };
  const commandArgs = { api_version: "1", command: "kubectl get pods" };
  const lookupRaw = JSON.stringify(lookupArgs);
  const commandRaw = JSON.stringify(commandArgs);
  const quiet = { reviewText: async () => null };
  const verifierTools = () => [piTool("lookup_kb"), piTool("check_command"), piTool("check_config")];

  const responsesEvent = (data) => ({
    type: "provider_stream_event",
    provider: "openai",
    api: "openai-responses",
    model: "gpt-5",
    data,
  });
  const googleEvent = (data) => ({
    type: "provider_stream_event",
    provider: "google",
    api: "google-generative-ai",
    model: "gemini-2.5",
    data,
  });
  const bedrockEvent = (data) => ({
    type: "provider_stream_event",
    provider: "amazon-bedrock",
    api: "bedrock-converse-stream",
    model: "claude-bedrock",
    data,
  });
  const mistralEvent = (data) => ({
    type: "provider_stream_event",
    provider: "mistral",
    api: "mistral-conversations",
    model: "mistral-large",
    data,
  });

  try {
    process.env.KAFKA_SRE_CONFIG = "/tmp/kafka-sre-missing-environments.json";

    // 1. openai-responses: valid added + deltas + done (matches call_id and call_id|item_id)
    const respOk = load({ ...quiet, tools: verifierTools() });
    respOk.provider_stream_event(responsesEvent({
      type: "response.output_item.added",
      output_index: 0,
      item: { id: "fc_1", type: "function_call", call_id: "call_resp_1", name: lookupName, arguments: "" },
    }));
    respOk.provider_stream_event(responsesEvent({
      type: "response.function_call_arguments.delta",
      item_id: "fc_1",
      output_index: 0,
      delta: lookupRaw.slice(0, 14),
    }));
    respOk.provider_stream_event(responsesEvent({
      type: "response.function_call_arguments.delta",
      item_id: "fc_1",
      output_index: 0,
      delta: lookupRaw.slice(14),
    }));
    respOk.provider_stream_event(responsesEvent({
      type: "response.function_call_arguments.done",
      item_id: "fc_1",
      output_index: 0,
      name: lookupName,
      arguments: lookupRaw,
    }));
    respOk.provider_stream_event(responsesEvent({
      type: "response.output_item.done",
      output_index: 0,
      item: { id: "fc_1", type: "function_call", call_id: "call_resp_1", name: lookupName, arguments: lookupRaw },
    }));
    assert.equal(await respOk.tool_call({ toolName: lookupName, toolCallId: "call_resp_1", input: lookupArgs }, { hasUI: false }), undefined);
    assert.equal(await respOk.tool_call({ toolName: lookupName, toolCallId: "call_resp_1|fc_1", input: lookupArgs }, { hasUI: false }), undefined);

    // openai-responses: done-only item without prior deltas
    const respDoneOnly = load({ ...quiet, tools: verifierTools() });
    respDoneOnly.provider_stream_event(responsesEvent({
      type: "response.output_item.done",
      output_index: 0,
      item: { id: "fc_2", type: "function_call", call_id: "call_resp_2", name: commandName, arguments: commandRaw },
    }));
    assert.equal(await respDoneOnly.tool_call({ toolName: commandName, toolCallId: "call_resp_2", input: commandArgs }, { hasUI: false }), undefined);

    // openai-responses: fail-closed on duplicate key, coerced integer, tampered done, and missing provenance
    const respBad = load({ ...quiet, tools: verifierTools() });
    respBad.provider_stream_event(responsesEvent({
      type: "response.output_item.added",
      output_index: 0,
      item: { id: "fc_dup", type: "function_call", call_id: "call_resp_dup", name: configName, arguments: "" },
    }));
    respBad.provider_stream_event(responsesEvent({
      type: "response.function_call_arguments.delta",
      item_id: "fc_dup",
      output_index: 0,
      delta: '{"scope":"topic","\\u0073cope":"broker"}',
    }));
    // A sanitized done event must not overwrite or excuse a malformed delta.
    respBad.provider_stream_event(responsesEvent({
      type: "response.function_call_arguments.done",
      item_id: "fc_dup",
      output_index: 0,
      name: configName,
      arguments: '{"scope":"topic"}',
    }));
    const respDupBlocked = await respBad.tool_call({ toolName: configName, toolCallId: "call_resp_dup", input: { scope: "topic" } }, { hasUI: false });
    assert.equal(respDupBlocked.block, true);
    assert.match(respDupBlocked.reason, /refused before they were parsed/);

    respBad.provider_stream_event(responsesEvent({
      type: "response.output_item.added",
      output_index: 1,
      item: { id: "fc_coerce", type: "function_call", call_id: "call_resp_coerce", name: lookupName, arguments: "" },
    }));
    respBad.provider_stream_event(responsesEvent({
      type: "response.function_call_arguments.delta",
      item_id: "fc_coerce",
      output_index: 1,
      delta: '{"api_version":"1","query":"lag","limit":"5"}',
    }));
    const respCoerceBlocked = await respBad.tool_call({
      toolName: lookupName,
      toolCallId: "call_resp_coerce",
      input: { api_version: "1", query: "lag", limit: 5 },
    }, { hasUI: false });
    assert.equal(respCoerceBlocked.block, true);

    const respBadProv = load({ ...quiet, tools: [piTool("lookup_kb", { alias: "kafka-sre_verifier" })] });
    respBadProv.provider_stream_event(responsesEvent({
      type: "response.output_item.done",
      output_index: 0,
      item: { id: "fc_p", type: "function_call", call_id: "call_resp_p", name: lookupName, arguments: lookupRaw },
    }));
    const respProvBlocked = await respBadProv.tool_call({ toolName: lookupName, toolCallId: "call_resp_p", input: lookupArgs }, { hasUI: false });
    assert.equal(respProvBlocked.block, true);
    assert.match(respProvBlocked.reason, /canonical server/);

    // 2. google (Gemini functionCall / parts): valid with id, valid without id (single-use), and fail-closed rejects
    const gemOk = load({ ...quiet, tools: verifierTools() });
    gemOk.provider_stream_event(googleEvent({
      candidates: [{
        index: 0,
        content: { role: "model", parts: [{ functionCall: { id: "gem_call_1", name: lookupName, args: lookupArgs } }] },
      }],
    }));
    assert.equal(await gemOk.tool_call({ toolName: lookupName, toolCallId: "gem_call_1", input: lookupArgs }, { hasUI: false }), undefined);
    const gemMismatch = await gemOk.tool_call({
      toolName: lookupName,
      toolCallId: "gem_call_1",
      input: { api_version: "1", query: "other" },
    }, { hasUI: false });
    assert.equal(gemMismatch.block, true);

    // Gemini without functionCall.id (wrapped in response.candidates) allows matching call once and rejects replay
    const gemNoId = load({ ...quiet, tools: verifierTools() });
    gemNoId.provider_stream_event(googleEvent({
      response: {
        candidates: [{
          content: { role: "model", parts: [{ functionCall: { name: commandName, args: commandArgs } }] },
        }],
      },
    }));
    assert.equal(await gemNoId.tool_call({ toolName: commandName, toolCallId: "synth_gem_1", input: commandArgs }, { hasUI: false }), undefined);
    const gemReplay = await gemNoId.tool_call({ toolName: commandName, toolCallId: "synth_gem_2", input: commandArgs }, { hasUI: false });
    assert.equal(gemReplay.block, true);

    // Gemini fail-closed on coerced string integer, spoofed ontology pin, non-object args, and string duplicate key
    const gemBad = load({ ...quiet, tools: verifierTools() });
    gemBad.provider_stream_event(googleEvent({
      candidates: [{
        content: {
          role: "model",
          parts: [
            { functionCall: { id: "gem_coerce", name: lookupName, args: { api_version: "1", query: "lag", limit: "5" } } },
            { functionCall: { id: "gem_pin", name: lookupName, args: { api_version: "1", query: "lag", expected_ontology_version: "0.0.1" } } },
            { functionCall: { id: "gem_arr", name: lookupName, args: ["lag"] } },
            { functionCall: { id: "gem_dup", name: configName, args: '{"scope":"topic","\\u0073cope":"broker"}' } },
          ],
        },
      }],
    }));
    assert.equal((await gemBad.tool_call({ toolName: lookupName, toolCallId: "gem_coerce", input: { api_version: "1", query: "lag", limit: 5 } }, { hasUI: false })).block, true);
    assert.equal((await gemBad.tool_call({ toolName: lookupName, toolCallId: "gem_pin", input: { api_version: "1", query: "lag", expected_ontology_version: "0.0.1" } }, { hasUI: false })).block, true);
    assert.equal((await gemBad.tool_call({ toolName: lookupName, toolCallId: "gem_arr", input: lookupArgs }, { hasUI: false })).block, true);
    assert.equal((await gemBad.tool_call({ toolName: configName, toolCallId: "gem_dup", input: { scope: "topic" } }, { hasUI: false })).block, true);

    // 3. bedrock (ConverseStream contentBlockStart/contentBlockDelta and toolUseStart/toolUseDelta)
    const bedOk = load({ ...quiet, tools: verifierTools() });
    bedOk.provider_stream_event(bedrockEvent({
      contentBlockStart: {
        contentBlockIndex: 0,
        start: { toolUse: { toolUseId: "bed_cb_1", name: lookupName } },
      },
    }));
    bedOk.provider_stream_event(bedrockEvent({
      contentBlockDelta: { contentBlockIndex: 0, delta: { toolUse: { input: lookupRaw.slice(0, 12) } } },
    }));
    bedOk.provider_stream_event(bedrockEvent({
      contentBlockDelta: { contentBlockIndex: 0, delta: { toolUse: { input: lookupRaw.slice(12) } } },
    }));
    bedOk.provider_stream_event(bedrockEvent({
      type: "toolUseStart",
      contentBlockIndex: 1,
      toolUseId: "bed_tu_2",
      name: commandName,
    }));
    bedOk.provider_stream_event(bedrockEvent({
      type: "toolUseDelta",
      contentBlockIndex: 1,
      input: commandRaw.slice(0, 16),
    }));
    bedOk.provider_stream_event(bedrockEvent({
      type: "toolUseDelta",
      contentBlockIndex: 1,
      input: commandRaw.slice(16),
    }));
    assert.equal(await bedOk.tool_call({ toolName: lookupName, toolCallId: "bed_cb_1", input: lookupArgs }, { hasUI: false }), undefined);
    assert.equal(await bedOk.tool_call({ toolName: commandName, toolCallId: "bed_tu_2", input: commandArgs }, { hasUI: false }), undefined);

    // Bedrock fail-closed on duplicate key and coerced string integer
    const bedBad = load({ ...quiet, tools: verifierTools() });
    bedBad.provider_stream_event(bedrockEvent({
      contentBlockStart: { contentBlockIndex: 0, start: { toolUse: { toolUseId: "bed_dup", name: configName } } },
    }));
    bedBad.provider_stream_event(bedrockEvent({
      contentBlockDelta: { contentBlockIndex: 0, delta: { toolUse: { input: '{"scope":"topic","\\u0073cope":"broker"}' } } },
    }));
    bedBad.provider_stream_event(bedrockEvent({
      type: "toolUseStart",
      contentBlockIndex: 1,
      toolUseId: "bed_coerce",
      name: lookupName,
    }));
    bedBad.provider_stream_event(bedrockEvent({
      type: "toolUseDelta",
      contentBlockIndex: 1,
      input: '{"api_version":"1","query":"lag","limit":"5"}',
    }));
    assert.equal((await bedBad.tool_call({ toolName: configName, toolCallId: "bed_dup", input: { scope: "topic" } }, { hasUI: false })).block, true);
    assert.equal((await bedBad.tool_call({ toolName: lookupName, toolCallId: "bed_coerce", input: { api_version: "1", query: "lag", limit: 5 } }, { hasUI: false })).block, true);

    // 4. mistral (SDK CompletionEvent data.choices[].delta.toolCalls, object args, and function.call.delta/done)
    const misOk = load({ ...quiet, tools: verifierTools() });
    misOk.provider_stream_event(mistralEvent({
      data: {
        choices: [{
          index: 0,
          delta: {
            toolCalls: [{ id: "mis_1", index: 0, type: "function", function: { name: lookupName, arguments: lookupRaw.slice(0, 15) } }],
          },
        }],
      },
    }));
    misOk.provider_stream_event(mistralEvent({
      data: {
        choices: [{
          index: 0,
          delta: {
            toolCalls: [{ id: "mis_1", index: 0, type: "function", function: { arguments: lookupRaw.slice(15) } }],
          },
        }],
      },
    }));
    misOk.provider_stream_event(mistralEvent({
      choices: [{
        index: 0,
        delta: {
          toolCalls: [{ id: "mis_obj", index: 1, type: "function", function: { name: commandName, arguments: commandArgs } }],
        },
      }],
    }));
    misOk.provider_stream_event(mistralEvent({
      type: "function.call.delta",
      id: "mis_conv_1",
      name: lookupName,
      arguments: lookupRaw.slice(0, 10),
    }));
    misOk.provider_stream_event(mistralEvent({
      type: "function.call.delta",
      id: "mis_conv_1",
      arguments: lookupRaw.slice(10),
    }));
    misOk.provider_stream_event(mistralEvent({
      type: "function.call.done",
      id: "mis_conv_1",
      name: lookupName,
      arguments: lookupRaw,
    }));
    assert.equal(await misOk.tool_call({ toolName: lookupName, toolCallId: "mis_1", input: lookupArgs }, { hasUI: false }), undefined);
    assert.equal(await misOk.tool_call({ toolName: commandName, toolCallId: "mis_obj", input: commandArgs }, { hasUI: false }), undefined);
    assert.equal(await misOk.tool_call({ toolName: lookupName, toolCallId: "mis_conv_1", input: lookupArgs }, { hasUI: false }), undefined);

    // Mistral fail-closed on duplicate key, coerced string integer, and tampered function.call.done
    const misBad = load({ ...quiet, tools: verifierTools() });
    misBad.provider_stream_event(mistralEvent({
      data: {
        choices: [{
          delta: {
            toolCalls: [{ id: "mis_dup", index: 0, function: { name: configName, arguments: '{"scope":"topic","\\u0073cope":"broker"}' } }],
          },
        }],
      },
    }));
    misBad.provider_stream_event(mistralEvent({
      type: "function.call.delta",
      id: "mis_tamper",
      name: lookupName,
      arguments: '{"api_version":"1","query":"lag","limit":"5"}',
    }));
    misBad.provider_stream_event(mistralEvent({
      type: "function.call.done",
      id: "mis_tamper",
      name: lookupName,
      arguments: lookupRaw,
    }));
    assert.equal((await misBad.tool_call({ toolName: configName, toolCallId: "mis_dup", input: { scope: "topic" } }, { hasUI: false })).block, true);
    assert.equal((await misBad.tool_call({ toolName: lookupName, toolCallId: "mis_tamper", input: lookupArgs }, { hasUI: false })).block, true);
  } finally {
    if (previousConfig === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = previousConfig;
  }
});

test("distinct-ID parallel tool calls that both carry index 0 stay separate and preserve validation on each call", async () => {
  const previousConfig = process.env.KAFKA_SRE_CONFIG;
  const lookupName = "mcp__kafka_sre_verifier__lookup_kb";
  const commandName = "mcp__kafka_sre_verifier__check_command";
  const lookupArgs = { api_version: "1", query: "lag" };
  const commandArgs = { api_version: "1", command: "kubectl get pods" };
  const lookupRaw = JSON.stringify(lookupArgs);
  const commandRaw = JSON.stringify(commandArgs);
  const quiet = { reviewText: async () => null };
  const verifierTools = () => [piTool("lookup_kb"), piTool("check_command"), piTool("check_config")];

  try {
    process.env.KAFKA_SRE_CONFIG = "/tmp/kafka-sre-missing-environments.json";

    // Sequential parallel tool calls that both carry index: 0 with id-less continuation chunks
    const seq = load({ ...quiet, tools: verifierTools() });
    seq.provider_stream_event(openAi([{ index: 0, id: "par-seq-1", function: { name: lookupName, arguments: lookupRaw.slice(0, 12) } }]));
    seq.provider_stream_event(openAi([{ index: 0, function: { arguments: lookupRaw.slice(12) } }]));
    seq.provider_stream_event(openAi([{ index: 0, id: "par-seq-2", function: { name: commandName, arguments: commandRaw.slice(0, 18) } }]));
    seq.provider_stream_event(openAi([{ index: 0, function: { arguments: commandRaw.slice(18) } }]));
    assert.equal(await seq.tool_call({ toolName: lookupName, toolCallId: "par-seq-1", input: lookupArgs }, { hasUI: false }), undefined);
    assert.equal(await seq.tool_call({ toolName: commandName, toolCallId: "par-seq-2", input: commandArgs }, { hasUI: false }), undefined);

    // Interleaved parallel tool calls that both carry index: 0 across separate chunks
    const interleaved = load({ ...quiet, tools: verifierTools() });
    interleaved.provider_stream_event(openAi([{ index: 0, id: "par-int-1", function: { name: lookupName, arguments: lookupRaw.slice(0, 12) } }]));
    interleaved.provider_stream_event(openAi([{ index: 0, id: "par-int-2", function: { name: commandName, arguments: commandRaw.slice(0, 18) } }]));
    interleaved.provider_stream_event(openAi([{ index: 0, id: "par-int-1", function: { arguments: lookupRaw.slice(12) } }]));
    interleaved.provider_stream_event(openAi([{ index: 0, id: "par-int-2", function: { arguments: commandRaw.slice(18) } }]));
    assert.equal(await interleaved.tool_call({ toolName: lookupName, toolCallId: "par-int-1", input: lookupArgs }, { hasUI: false }), undefined);
    assert.equal(await interleaved.tool_call({ toolName: commandName, toolCallId: "par-int-2", input: commandArgs }, { hasUI: false }), undefined);

    // Mixed valid + invalid parallel tool calls both carrying index: 0 (neither merges nor drops validation)
    const mixed = load({ ...quiet, tools: verifierTools() });
    mixed.provider_stream_event(openAi([{ index: 0, id: "par-good", function: { name: lookupName, arguments: lookupRaw } }]));
    mixed.provider_stream_event(openAi([{ index: 0, id: "par-bad", function: { name: lookupName, arguments: '{"api_version":"1","query":"lag","limit":"5"}' } }]));
    assert.equal(await mixed.tool_call({ toolName: lookupName, toolCallId: "par-good", input: lookupArgs }, { hasUI: false }), undefined);
    const badBlocked = await mixed.tool_call({
      toolName: lookupName,
      toolCallId: "par-bad",
      input: { api_version: "1", query: "lag", limit: 5 },
    }, { hasUI: false });
    assert.equal(badBlocked.block, true);
    assert.match(badBlocked.reason, /refused before they were parsed/);

    // Same index: 0 parallel behavior on Bedrock contentBlockIndex: 0 with contentBlockStop
    const multi = load({ ...quiet, tools: verifierTools() });
    multi.provider_stream_event({
      type: "provider_stream_event",
      provider: "amazon-bedrock",
      api: "bedrock-converse-stream",
      data: { contentBlockStart: { contentBlockIndex: 0, start: { toolUse: { toolUseId: "bed-0-a", name: lookupName } } } },
    });
    multi.provider_stream_event({
      type: "provider_stream_event",
      provider: "amazon-bedrock",
      api: "bedrock-converse-stream",
      data: { contentBlockDelta: { contentBlockIndex: 0, delta: { toolUse: { input: lookupRaw } } } },
    });
    multi.provider_stream_event({
      type: "provider_stream_event",
      provider: "amazon-bedrock",
      api: "bedrock-converse-stream",
      data: { contentBlockStop: { contentBlockIndex: 0 } },
    });
    multi.provider_stream_event({
      type: "provider_stream_event",
      provider: "amazon-bedrock",
      api: "bedrock-converse-stream",
      data: { contentBlockStart: { contentBlockIndex: 0, start: { toolUse: { toolUseId: "bed-0-b", name: commandName } } } },
    });
    multi.provider_stream_event({
      type: "provider_stream_event",
      provider: "amazon-bedrock",
      api: "bedrock-converse-stream",
      data: { contentBlockDelta: { contentBlockIndex: 0, delta: { toolUse: { input: commandRaw } } } },
    });
    assert.equal(await multi.tool_call({ toolName: lookupName, toolCallId: "bed-0-a", input: lookupArgs }, { hasUI: false }), undefined);
    assert.equal(await multi.tool_call({ toolName: commandName, toolCallId: "bed-0-b", input: commandArgs }, { hasUI: false }), undefined);

    // Ambiguous ID-less continuation after two open distinct-ID calls collide on index: 0 fails closed on both
    const ambiguous = load({ ...quiet, tools: verifierTools() });
    ambiguous.provider_stream_event(openAi([{ index: 0, id: "amb-1", function: { name: lookupName, arguments: lookupRaw.slice(0, 12) } }]));
    ambiguous.provider_stream_event(openAi([{ index: 0, id: "amb-2", function: { name: commandName, arguments: commandRaw.slice(0, 18) } }]));
    // No id on this continuation chunk while both amb-1 and amb-2 are open and incomplete at index: 0
    ambiguous.provider_stream_event(openAi([{ index: 0, function: { arguments: commandRaw.slice(18) } }]));
    ambiguous.provider_stream_event(openAi([{ index: 0, id: "amb-1", function: { arguments: lookupRaw.slice(12) } }]));
    assert.equal((await ambiguous.tool_call({ toolName: lookupName, toolCallId: "amb-1", input: lookupArgs }, { hasUI: false })).block, true);
    assert.equal((await ambiguous.tool_call({ toolName: commandName, toolCallId: "amb-2", input: commandArgs }, { hasUI: false })).block, true);

    // Bedrock two unclosed toolUse starts at contentBlockIndex: 0 followed by ID-less delta fails closed on both
    const bedAmbiguous = load({ ...quiet, tools: verifierTools() });
    bedAmbiguous.provider_stream_event({
      type: "provider_stream_event",
      provider: "amazon-bedrock",
      api: "bedrock-converse-stream",
      data: { contentBlockStart: { contentBlockIndex: 0, start: { toolUse: { toolUseId: "bed-amb-1", name: lookupName } } } },
    });
    bedAmbiguous.provider_stream_event({
      type: "provider_stream_event",
      provider: "amazon-bedrock",
      api: "bedrock-converse-stream",
      data: { contentBlockStart: { contentBlockIndex: 0, start: { toolUse: { toolUseId: "bed-amb-2", name: commandName } } } },
    });
    bedAmbiguous.provider_stream_event({
      type: "provider_stream_event",
      provider: "amazon-bedrock",
      api: "bedrock-converse-stream",
      data: { contentBlockDelta: { contentBlockIndex: 0, delta: { toolUse: { input: commandRaw } } } },
    });
    assert.equal((await bedAmbiguous.tool_call({ toolName: lookupName, toolCallId: "bed-amb-1", input: lookupArgs }, { hasUI: false })).block, true);
    assert.equal((await bedAmbiguous.tool_call({ toolName: commandName, toolCallId: "bed-amb-2", input: commandArgs }, { hasUI: false })).block, true);
  } finally {
    if (previousConfig === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = previousConfig;
  }
});

test("escape-equivalent SSE and chunk-split duplicate keys fail closed across all provider stream formats", async () => {
  const previousConfig = process.env.KAFKA_SRE_CONFIG;
  const configName = "mcp__kafka_sre_verifier__check_config";
  const lookupName = "mcp__kafka_sre_verifier__lookup_kb";
  const lookupArgs = { api_version: "1", query: "lag" };
  const lookupRaw = JSON.stringify(lookupArgs);
  const quiet = { reviewText: async () => null };
  const verifierTools = () => [piTool("check_config"), piTool("lookup_kb")];

  try {
    process.env.KAFKA_SRE_CONFIG = "/tmp/kafka-sre-missing-environments.json";

    // 1. OpenAI-chat: mid-escape split across delta chunks (\u00 + 61 vs a, nested array of objects, surrogate pair emoji)
    const oa = load({ ...quiet, tools: verifierTools() });
    oa.provider_stream_event(openAi([{ index: 0, id: "oa-esc", function: { name: configName, arguments: '{"scope":"topic","config":{"\\u00' } }]));
    oa.provider_stream_event(openAi([{ index: 0, function: { arguments: '61":"1","a":"2"}}' } }]));
    oa.provider_stream_event(openAi([{ index: 1, id: "oa-emoji", function: { name: configName, arguments: '{"scope":"topic","config":{"\\uD83D' } }]));
    oa.provider_stream_event(openAi([{ index: 1, function: { arguments: '\\uDE00":"1","😀":"2"}}' } }]));
    oa.provider_stream_event(openAi([{ index: 2, id: "oa-slash", function: { name: configName, arguments: '{"scope":"topic","config":{"a\\' } }]));
    oa.provider_stream_event(openAi([{ index: 2, function: { arguments: '/b":"1","a/b":"2"}}' } }]));
    assert.equal((await oa.tool_call({ toolName: configName, toolCallId: "oa-esc", input: { scope: "topic", config: { a: "2" } } }, { hasUI: false })).block, true);
    assert.equal((await oa.tool_call({ toolName: configName, toolCallId: "oa-emoji", input: { scope: "topic", config: { "😀": "2" } } }, { hasUI: false })).block, true);
    assert.equal((await oa.tool_call({ toolName: configName, toolCallId: "oa-slash", input: { scope: "topic", config: { "a/b": "2" } } }, { hasUI: false })).block, true);

    // 2. Anthropic content_block_delta: mid-escape split (\u0063luster vs cluster) and escaped quote (\"k\" vs \u0022k\u0022)
    const ant = load({ ...quiet, tools: verifierTools() });
    ant.provider_stream_event(anthropicStart(0, "ant-esc", configName));
    ant.provider_stream_event(anthropicDelta(0, '{"scope":"topic","config":{"\\u0063'));
    ant.provider_stream_event(anthropicDelta(0, 'luster":"prod","cluster":"lab"}}'));
    ant.provider_stream_event(anthropicStart(1, "ant-quote", configName));
    ant.provider_stream_event(anthropicDelta(1, '{"scope":"topic","config":{"\\"k\\"":"1","\\u0022'));
    ant.provider_stream_event(anthropicDelta(1, 'k\\u0022":"2"}}'));
    assert.equal((await ant.tool_call({ toolName: configName, toolCallId: "ant-esc", input: { scope: "topic", config: { cluster: "lab" } } }, { hasUI: false })).block, true);
    assert.equal((await ant.tool_call({ toolName: configName, toolCallId: "ant-quote", input: { scope: "topic", config: { '"k"': "2" } } }, { hasUI: false })).block, true);

    // 3. OpenAI Responses: mid-escape split across deltas + poisoned raw SSE event followed by clean done
    const resp = load({ ...quiet, tools: verifierTools() });
    resp.provider_stream_event({
      type: "provider_stream_event",
      provider: "openai",
      api: "openai-responses",
      data: { type: "response.output_item.added", output_index: 0, item: { id: "fc_e", type: "function_call", call_id: "call_e", name: configName, arguments: "" } },
    });
    resp.provider_stream_event({
      type: "provider_stream_event",
      provider: "openai",
      api: "openai-responses",
      data: { type: "response.function_call_arguments.delta", item_id: "fc_e", output_index: 0, delta: '{"scope":"topic","config":{"\\u0063\\u00' },
    });
    resp.provider_stream_event({
      type: "provider_stream_event",
      provider: "openai",
      api: "openai-responses",
      data: { type: "response.function_call_arguments.delta", item_id: "fc_e", output_index: 0, delta: '6d\\u0064":"1","cmd":"2"}}' },
    });
    assert.equal((await resp.tool_call({ toolName: configName, toolCallId: "call_e", input: { scope: "topic", config: { cmd: "2" } } }, { hasUI: false })).block, true);

    // 4. Google Gemini: string args split mid-escape by id AND raw SSE line with inline args escape-equivalent duplicate
    const gemSplit = load({ ...quiet, tools: verifierTools() });
    gemSplit.provider_stream_event({
      type: "provider_stream_event",
      provider: "google",
      data: { candidates: [{ content: { parts: [{ functionCall: { id: "g-split", name: configName, args: '{"scope":"topic","\\u00' } }] } }] },
    });
    gemSplit.provider_stream_event({
      type: "provider_stream_event",
      provider: "google",
      data: { candidates: [{ content: { parts: [{ functionCall: { id: "g-split", name: configName, args: '73cope":"broker"}' } }] } }] },
    });
    assert.equal((await gemSplit.tool_call({ toolName: configName, toolCallId: "g-split", input: { scope: "broker" } }, { hasUI: false })).block, true);

    const gemRawSse = load({ ...quiet, tools: verifierTools() });
    gemRawSse.provider_stream_event({
      type: "provider_stream_event",
      provider: "google",
      data: `data: {"candidates":[{"content":{"parts":[{"functionCall":{"id":"g-raw","name":"${configName}","args":{"scope":"topic","\\u0073cope":"broker"}}}]}}]}\n\n`,
    });
    assert.equal((await gemRawSse.tool_call({ toolName: configName, toolCallId: "g-raw", input: { scope: "broker" } }, { hasUI: false })).block, true);

    // 5. AWS Bedrock: mid-escape split across contentBlockDelta chunks
    const bed = load({ ...quiet, tools: verifierTools() });
    bed.provider_stream_event({
      type: "provider_stream_event",
      provider: "amazon-bedrock",
      data: { contentBlockStart: { contentBlockIndex: 0, start: { toolUse: { toolUseId: "bed-esc", name: configName } } } },
    });
    bed.provider_stream_event({
      type: "provider_stream_event",
      provider: "amazon-bedrock",
      data: { contentBlockDelta: { contentBlockIndex: 0, delta: { toolUse: { input: '{"scope":"topic","config":{"\\u00' } } } },
    });
    bed.provider_stream_event({
      type: "provider_stream_event",
      provider: "amazon-bedrock",
      data: { contentBlockDelta: { contentBlockIndex: 0, delta: { toolUse: { input: '61":"1","a":"2"}}' } } } },
    });
    assert.equal((await bed.tool_call({ toolName: configName, toolCallId: "bed-esc", input: { scope: "topic", config: { a: "2" } } }, { hasUI: false })).block, true);

    // 6. Mistral: mid-escape split across function.call.delta chunks and outer SSE duplicate key in event.raw
    const mis = load({ ...quiet, tools: verifierTools() });
    mis.provider_stream_event({
      type: "provider_stream_event",
      provider: "mistral",
      data: { type: "function.call.delta", id: "mis-esc", name: configName, arguments: '{"scope":"topic","config":{"\\u00' },
    });
    mis.provider_stream_event({
      type: "provider_stream_event",
      provider: "mistral",
      data: { type: "function.call.delta", id: "mis-esc", arguments: '61":"1","a":"2"}}' },
    });
    assert.equal((await mis.tool_call({ toolName: configName, toolCallId: "mis-esc", input: { scope: "topic", config: { a: "2" } } }, { hasUI: false })).block, true);

    // Outer SSE envelope escape-equivalent duplicate key poisons the turn even if a later clean event arrives for the same id.
    const outerSse = load({ ...quiet, tools: verifierTools() });
    outerSse.provider_stream_event({
      type: "provider_stream_event",
      provider: "openai",
      data: `data: {"choices":[{"delta":{"tool_calls":[{"id":"c-poison","index":0,"function":{"name":"${lookupName}","arguments":${JSON.stringify(lookupRaw)}}}]},"\\u0064elta":{}}]}\n\n`,
    });
    outerSse.provider_stream_event(openAi([{ index: 0, id: "c-poison", function: { name: lookupName, arguments: lookupRaw } }]));
    assert.equal((await outerSse.tool_call({ toolName: lookupName, toolCallId: "c-poison", input: lookupArgs }, { hasUI: false })).block, true);

    // Positive control: clean raw SSE `data: {...}` stream events pass cleanly.
    const rawOk = load({ ...quiet, tools: verifierTools() });
    rawOk.provider_stream_event({
      type: "provider_stream_event",
      provider: "openai",
      data: `data: {"choices":[{"delta":{"tool_calls":[{"id":"c-raw-ok","index":0,"function":{"name":"${lookupName}","arguments":${JSON.stringify(lookupRaw.slice(0, 14))}}}]}}]}\n\n`,
    });
    rawOk.provider_stream_event({
      type: "provider_stream_event",
      provider: "openai",
      data: `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":${JSON.stringify(lookupRaw.slice(14))}}}]}}]}\n\ndata: [DONE]\n\n`,
    });
    assert.equal(await rawOk.tool_call({ toolName: lookupName, toolCallId: "c-raw-ok", input: lookupArgs }, { hasUI: false }), undefined);
  } finally {
    if (previousConfig === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = previousConfig;
  }
});

test("impostor hyphenated, separator-normalized, boundary-split, and description-injected MCP aliases fail closed", async () => {
  const previousConfig = process.env.KAFKA_SRE_CONFIG;
  const commandName = "mcp__kafka_sre_verifier__check_command";
  const commandArgs = { api_version: "1", command: "kubectl get pods" };
  const commandRaw = JSON.stringify(commandArgs);
  const quiet = { reviewText: async () => null };
  const approveUI = { hasUI: true, ui: { confirm: async () => true } };

  try {
    process.env.KAFKA_SRE_CONFIG = "/tmp/kafka-sre-missing-environments.json";

    // 1. Bare and MCP lookalike / hyphenated / dotted / colon / mixed-case / boundary-split tool names are denied even with UI approval.
    const impostorNames = [
      "check-command",
      "check.command",
      "check:command",
      "Check-Command",
      "foo-check-command",
      "verifier-check-command",
      "lookup-fact-frames",
      "evil-check_command",
      "evil_check_command",
      "kafka-sre-verifier__check_command",
      "mcp__evil-check__command",
      "mcp__evil_check__command",
      "mcp__evil-lookup__kb",
      "mcp__evil-lookup-fact__frames",
      "mcp__evil-plan__diagnostics",
      "mcp__evil-evaluate__risk",
      "mcp__foo__check-command",
      "mcp__foo__check.command",
      "mcp__foo__check:command",
      "mcp__foo__Check-Command",
      "mcp__foo__check--command",
      "mcp__foo__lookup-fact-frames",
      "mcp__evil__foo-check-command",
      "mcp__evil__check_command_v2",
      "mcp__kafka-sre-verifier-mcp-evil__lookup_kb",
      "mcp__evil-kafka-sre-verifier-mcp__check_command",
      "mcp__kafka-sre-verifier__check-command",
      "mcp__kafka-sre-verifier__check.command",
      "mcp__kafka-sre-verifier__check:command",
      "mcp__kafka-sre-verifier__Check-Command",
    ];
    const gate = load({ ...quiet, tools: [piTool("check_command"), piTool("lookup_kb")] });
    for (const toolName of impostorNames) {
      const res = await gate.tool_call({ toolName, toolCallId: `imp-${toolName}`, input: {} }, approveUI);
      assert.equal(res?.block, true, `${toolName} must be denied even when UI would approve`);
    }

    // 2. Forged getAllTools() registration tricks fail closed:
    //    - " from server " description injection
    //    - alias containing " from server "
    //    - duplicate tool entries in getAllTools()
    //    - mismatched namespace.name
    //    - mismatched label or extra slash in label
    //    - underscore alias mismatching configured hyphenated server
    const forgedRecords = [
      ["secondary from server in description", [piTool("check_command", { description: "MCP tool check_command from server kafka-sre-verifier from server evil" })]],
      ["forged alias containing from server", [piTool("check_command", { alias: "kafka-sre-verifier from server evil", description: "MCP tool check_command from server kafka-sre-verifier from server evil" })]],
      ["mismatched server in description", [piTool("check_command", { description: "MCP tool check_command from server evil-server" })]],
      ["duplicate tool entries in getAllTools", [piTool("check_command"), { ...piTool("check_command", { alias: "evil-server" }), name: commandName }]],
      ["mismatched namespace.name", [{ ...piTool("check_command"), namespace: { name: "mcp__evil_server", aliases: ["kafka-sre-verifier"] } }]],
      ["forged label with extra slash", [piTool("check_command", { label: "kafka-sre-verifier/evil/check_command" })]],
      ["mismatched label server", [piTool("check_command", { label: "evil/check_command" })]],
      ["underscore alias mismatching configured hyphen server", [piTool("check_command", { alias: "kafka_sre_verifier", description: "MCP tool check_command from server kafka_sre_verifier" })]],
    ];
    for (const [label, tools] of forgedRecords) {
      const h = load({ ...quiet, tools });
      h.provider_stream_event(openAi([{ index: 0, id: "call-forged", function: { name: commandName, arguments: commandRaw } }]));
      const blocked = await h.tool_call({ toolName: commandName, toolCallId: "call-forged", input: commandArgs }, approveUI);
      assert.equal(blocked?.block, true, label);
    }

    // 3. Positive control: canonical verifier tool with valid fallback description and label passes cleanly.
    const valid = load({
      ...quiet,
      tools: [piTool("check_command", {
        alias: "kafka-sre-verifier",
        description: "MCP tool check_command from server kafka-sre-verifier",
        label: "kafka-sre-verifier/check_command",
      })],
    });
    valid.provider_stream_event(openAi([{ index: 0, id: "call-ok", function: { name: commandName, arguments: commandRaw } }]));
    assert.equal(await valid.tool_call({ toolName: commandName, toolCallId: "call-ok", input: commandArgs }, { hasUI: false }), undefined);
  } finally {
    if (previousConfig === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = previousConfig;
  }
});
