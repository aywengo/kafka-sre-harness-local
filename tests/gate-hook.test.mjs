import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { gateToolCall } from "../src/gate-hook.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const hook = path.join(root, "scripts", "claude-gate.mjs");

const ENVIRONMENTS = {
  environments: [
    { name: "lab", trust: "allow-all", kubeContext: "kind-lab", namespace: "kafka", kafka: "lab" },
    { name: "demo", trust: "ask", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo" },
    { name: "prod", trust: "read-only", kubeContext: "prod-strimzi", namespace: "kafka", kafka: "payments" },
  ],
};

async function configFile(content = ENVIRONMENTS) {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-gate-"));
  const file = path.join(dir, "clusters.json");
  await writeFile(file, typeof content === "string" ? content : JSON.stringify(content), "utf8");
  return file;
}

test("a read is allowed, a write follows the environment's trust, and a secret is never unlocked", async () => {
  const configFile_ = await configFile();
  const gate = (command, env = {}) => gateToolCall({ toolName: "Bash", command }, { configFile: configFile_, env });

  assert.equal((await gate("kubectl --context prod-strimzi get pods -n kafka")).action, "allow");
  assert.equal((await gate("ls -la")).action, "allow", "not a Kafka command at all");

  const prod = await gate("kubectl --context prod-strimzi delete pod x -n kafka");
  assert.equal(prod.action, "deny", "read-only");
  assert.match(prod.reason, /prod/);
  assert.equal((await gate("kubectl --context kind-strimzi delete pod x -n kafka")).action, "ask", "an environment that asks");
  assert.equal((await gate("kubectl --context kind-lab delete pod x -n kafka")).action, "allow", "allow-all");

  // A secret is blocked everywhere, even where writes are allowed.
  assert.equal((await gate("kubectl --context kind-lab get secret x -o yaml")).action, "deny");
  assert.equal((await gate("kubectl get pods; rm -rf /")).action, "deny", "shell metacharacters");
});

test("with no environments file, a write is refused unless writes are switched on, and then it is asked", async () => {
  const missing = path.join(await mkdtemp(path.join(tmpdir(), "kafka-sre-gate-")), "none.json");
  const gate = (env) => gateToolCall({ toolName: "Bash", command: "kubectl delete pod x -n kafka" }, { configFile: missing, env });
  assert.equal((await gate({})).action, "deny");
  assert.equal((await gate({ KAFKA_SRE_ALLOW_WRITES: "1" })).action, "ask");
  assert.equal((await gateToolCall({ toolName: "Bash", command: "kubectl get pods" }, { configFile: missing, env: {} })).action, "allow");
});

test("an unreadable or invalid environments file refuses the call rather than letting it through", async () => {
  const broken = await configFile("{ not json");
  const result = await gateToolCall({ toolName: "Bash", command: "kubectl get pods" }, { configFile: broken, env: {} });
  assert.equal(result.action, "deny");
  assert.notEqual(result.reason, "");
  assert.equal((await gateToolCall({ toolName: "Bash", command: 42 }, { configFile: broken, env: {} })).action, "deny", "a command that is not text");
});

test("an MCP write is gated like a shell write, a read passes, and other tools are left to the harness", async () => {
  const file = await configFile();
  const call = (toolName) => gateToolCall({ toolName }, { configFile: file, env: {} });
  assert.equal((await call("mcp__schema-registry__get_subjects")).action, "allow");
  assert.notEqual((await call("mcp__schema-registry__register_schema")).action, "allow");
  for (const tool of ["Read", "Edit", "Write", "Grep", "Glob"]) assert.equal((await call(tool)).action, "skip", tool);
});

function runHook(input, env = {}) {
  const run = spawnSync(process.execPath, [hook], { input, encoding: "utf8", env: { PATH: process.env.PATH, ...env } });
  return { status: run.status, stdout: run.stdout, stderr: run.stderr, answer: run.stdout.trim() ? JSON.parse(run.stdout).hookSpecificOutput : null };
}

test("the Claude Code hook answers deny, ask, or nothing, in the shape Claude Code reads", async () => {
  const file = await configFile();
  const event = (command, tool_name = "Bash") => JSON.stringify({ tool_name, tool_input: { command } });

  const denied = runHook(event("kubectl --context prod-strimzi delete pod x -n kafka"), { KAFKA_SRE_CONFIG: file });
  assert.equal(denied.status, 0, "the answer is the JSON, not an exit code");
  assert.equal(denied.answer.hookEventName, "PreToolUse");
  assert.equal(denied.answer.permissionDecision, "deny");
  assert.match(denied.answer.permissionDecisionReason, /^Kafka SRE write gate: .*prod/);

  assert.equal(runHook(event("kubectl --context kind-strimzi delete pod x -n kafka"), { KAFKA_SRE_CONFIG: file }).answer.permissionDecision, "ask");

  // An allowed call and an unrelated tool say nothing, so Claude Code's own permission rules decide.
  assert.equal(runHook(event("kubectl --context prod-strimzi get pods -n kafka"), { KAFKA_SRE_CONFIG: file }).stdout, "");
  assert.equal(runHook(JSON.stringify({ tool_name: "Read", tool_input: { file_path: "x" } }), { KAFKA_SRE_CONFIG: file }).stdout, "");
});

test("the Claude Code hook fails closed on input it cannot read and on a broken config", async () => {
  const garbage = runHook("not json at all");
  assert.equal(garbage.status, 0);
  assert.equal(garbage.answer.permissionDecision, "deny");
  assert.match(garbage.answer.permissionDecisionReason, /could not decide/);
  assert.equal(runHook("").answer.permissionDecision, "deny", "no input");

  const broken = await configFile("{ nope");
  const refused = runHook(JSON.stringify({ tool_name: "Bash", tool_input: { command: "kubectl get pods" } }), { KAFKA_SRE_CONFIG: broken });
  assert.equal(refused.answer.permissionDecision, "deny");
});

test("the project's Claude Code settings run that hook on Bash and MCP calls", async () => {
  const { readFile } = await import("node:fs/promises");
  const settings = JSON.parse(await readFile(path.join(root, ".claude", "settings.json"), "utf8"));
  const entry = settings.hooks.PreToolUse[0];
  assert.match(entry.matcher, /Bash/);
  assert.match(entry.matcher, /mcp__/);
  assert.match(entry.hooks[0].command, /scripts\/claude-gate\.mjs/);
  assert.equal(entry.hooks[0].type, "command");
});
