import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { createServer } from "node:http";
import test from "node:test";
import { NO_OPTION_EVAL_ENV } from "./option-eval-fixture.mjs";
import { fileURLToPath } from "node:url";
import { gateToolCall } from "../src/gate-hook.mjs";
import { passEnvelope } from "../src/verifier.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const hook = path.join(root, "scripts", "claude-gate.mjs");

// Every test that calls gateToolCall passes this clock; evidence below is dated the day before.
const NOW = new Date("2026-12-02T00:00:00Z");

function environments(verifiedAt) {
  return {
    environments: [
      { name: "lab", trust: "allow-all", kubeContext: "kind-lab", namespace: "kafka", kafka: "lab", mcp: ["schema-registry-lab"], ownership: { verifiedAt, gitopsManaged: false } },
      { name: "demo", trust: "ask", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo", mcp: ["schema-registry"], ownership: { verifiedAt, gitopsManaged: true, gitopsController: "argocd" } },
      // No ownership evidence recorded for prod.
      { name: "prod", trust: "read-only", kubeContext: "prod-strimzi", namespace: "kafka", kafka: "payments" },
    ],
  };
}

const ENVIRONMENTS = environments("2026-12-01");
// The spawned hook reads the real clock, so its evidence is dated today.
const LIVE_ENVIRONMENTS = environments(new Date().toISOString());

async function configFile(content = ENVIRONMENTS) {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-gate-"));
  const file = path.join(dir, "clusters.json");
  await writeFile(file, typeof content === "string" ? content : JSON.stringify(content), "utf8");
  return file;
}

test("a read is allowed, a write follows the environment's trust, and a secret is never unlocked", async () => {
  const configFile_ = await configFile();
  const gate = (command) => gateToolCall({ toolName: "Bash", command }, { configFile: configFile_, now: NOW });

  assert.equal((await gate("kubectl --context prod-strimzi get pods -n kafka")).action, "allow");
  assert.equal((await gate("ls -la")).action, "allow", "not a Kafka command at all");
  assert.equal((await gate('git commit -m "token=abc"')).action, "allow", "a binary the gate does not cover");

  const prod = await gate("kubectl --context prod-strimzi delete pod x -n kafka");
  assert.equal(prod.action, "deny", "no ownership evidence, and read-only");
  assert.match(prod.reason, /prod/);
  assert.equal((await gate("kubectl --context kind-strimzi delete pod x -n kafka")).action, "ask", "an environment that asks");
  assert.equal((await gate("kubectl --context kind-strimzi annotate pod x a=b -n kafka")).action, "ask");
  assert.equal((await gate("kubectl --context kind-lab annotate pod x a=b -n kafka")).action, "allow", "a write under allow-all");
  const destructive = await gate("kubectl --context kind-lab delete pod x -n kafka");
  assert.equal(destructive.action, "ask", "a destructive call under allow-all still goes to the operator");
  assert.match(destructive.reason, /approval for each call/);
  const redirected = await gate("kubectl --context kind-strimzi patch kafka demo --type merge -p {} -n kafka");
  assert.equal(redirected.action, "deny", "a redirect refuses");
  assert.match(redirected.reason, /pull request in the GitOps repository reconciled by argocd/);

  // A secret is blocked everywhere, even where writes are allowed.
  assert.equal((await gate("kubectl --context kind-lab get secret x -o yaml")).action, "deny");
  assert.equal((await gate("kubectl get pods; rm -rf /")).action, "deny", "shell metacharacters");
  assert.equal((await gate("helm --kube-context kind-lab upgrade r ./chart --set auth.password=EXAMPLE")).action, "deny");
});

test("evidence that is stale holds the call at the hook, and the clock is the injected one", async () => {
  const file = await configFile();
  const gate = (now) => gateToolCall({ toolName: "Bash", command: "kubectl --context kind-lab annotate pod x a=b -n kafka" }, { configFile: file, now });
  assert.equal((await gate(new Date("2026-12-02T00:00:00Z"))).action, "allow");
  const stale = await gate(new Date("2027-03-01T00:00:00Z"));
  assert.equal(stale.action, "deny");
  assert.match(stale.reason, /ownership evidence/i);
});

test("with no environments file, a mutation is refused (there is no ownership evidence) and a read is allowed", async () => {
  const missing = path.join(await mkdtemp(path.join(tmpdir(), "kafka-sre-gate-")), "none.json");
  const gate = (command) => gateToolCall({ toolName: "Bash", command }, { configFile: missing, now: NOW });
  const refused = await gate("kubectl delete pod x -n kafka");
  assert.equal(refused.action, "deny");
  assert.match(refused.reason, /ownership evidence/i);
  assert.equal((await gate("kubectl annotate pod x a=b -n kafka")).action, "deny");
  assert.equal((await gate("kubectl get pods")).action, "allow");
});

test("an unreadable or invalid environments file refuses the call rather than letting it through", async () => {
  const broken = await configFile("{ not json");
  const result = await gateToolCall({ toolName: "Bash", command: "kubectl get pods" }, { configFile: broken, now: NOW });
  assert.equal(result.action, "deny");
  assert.notEqual(result.reason, "");
  assert.equal((await gateToolCall({ toolName: "Bash", command: 42 }, { configFile: broken, now: NOW })).action, "deny", "a command that is not text");
  const badOwnership = await configFile({ environments: [{ name: "x", kubeContext: "c", ownership: { verifiedAt: "2026-12-01" } }] });
  const refused = await gateToolCall({ toolName: "Bash", command: "kubectl get pods" }, { configFile: badOwnership, now: NOW });
  assert.equal(refused.action, "deny");
  assert.match(refused.reason, /ownership\.gitopsManaged/);
});

test("an MCP write is gated like a shell write, a read passes, and other tools are left to the harness", async () => {
  const file = await configFile();
  const call = (toolName, toolInput) => gateToolCall({ toolName, toolInput }, { configFile: file, now: NOW });
  assert.equal((await call("mcp__schema-registry__get_subjects")).action, "allow");
  assert.notEqual((await call("mcp__schema-registry__register_schema")).action, "allow");
  assert.equal((await call("mcp__schema-registry__register_schema")).action, "ask", "demo asks");
  assert.equal((await call("mcp__schema-registry-lab__register_schema")).action, "allow", "lab, a write under allow-all");
  assert.equal((await call("mcp__schema-registry-lab__delete_subject")).action, "ask", "lab, a destructive call under allow-all");
  for (const tool of ["Read", "Edit", "Write", "Grep", "Glob"]) assert.equal((await call(tool)).action, "skip", tool);
});

test("the tool input reaches the gate, so a credential or shell fragment in it is refused", async () => {
  const file = await configFile();
  const call = (toolInput) => gateToolCall({ toolName: "mcp__schema-registry__get_subjects", toolInput }, { configFile: file, now: NOW });
  assert.equal((await call({ subject: "orders-value" })).action, "allow");
  assert.equal((await call(undefined)).action, "allow");
  assert.equal((await call({ password: "EXAMPLE" })).action, "deny");
  assert.equal((await call({ options: { token: "EXAMPLE" } })).action, "deny");
  assert.equal((await call({ subject: "orders-value; echo done" })).action, "deny");
});

let verifierUrl;
let verifierServer;
// The hook's audit records go here, never into the repo's outbox/.
const auditDir = path.join(await mkdtemp(path.join(tmpdir(), "kafka-sre-gate-audit-")), "audit");

const PASS_TOOLS = new Set(["check_action", "plan_diagnostics", "check_config", "check_manifest", "check_command"]);

test.before(async () => {
  // The hook now asks the verifier before an allow or an ask. These cases are
  // about the write gate, so the stand-in answers pass and keeps that decision.
  const server = createServer((req, res) => {
    const name = req.url.split("?")[0].replace("/v1/", "").replaceAll("-", "_");
    const chunks = [];
    req.on("data", (chunk) => chunks.push(chunk));
    req.on("end", () => {
      let gate = "tool-execution";
      try {
        const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
        if (body.gate_context === "proposal") gate = "proposal";
      } catch { /* the pass envelope still names a gate */ }
      const tool = PASS_TOOLS.has(name) ? name : "check_command";
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(passEnvelope(tool, tool === "plan_diagnostics" ? "proposal" : gate)));
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  verifierUrl = `http://127.0.0.1:${server.address().port}`;
  verifierServer = server;
});

test.after(async () => {
  if (verifierServer) await new Promise((resolve) => verifierServer.close(resolve));
});

// Async on purpose. spawnSync would block this process, and the stand-in
// verifier could not answer until the hook gave up.
function runHook(input, env = {}) {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [hook], {
      env: { PATH: process.env.PATH, ...NO_OPTION_EVAL_ENV, KAFKA_SRE_VERIFIER_URL: verifierUrl, KAFKA_SRE_AUDIT: auditDir, ...env },
      stdio: ["pipe", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("exit", (status) => {
      resolve({ status, stdout, stderr, answer: stdout.trim() ? JSON.parse(stdout).hookSpecificOutput : null });
    });
    child.stdin.end(input);
  });
}

test("the Claude Code hook answers deny, ask, or nothing, in the shape Claude Code reads", async () => {
  // The hook reads the real clock, so this config's evidence is dated today.
  const file = await configFile(LIVE_ENVIRONMENTS);
  const event = (command, tool_name = "Bash") => JSON.stringify({ tool_name, tool_input: { command } });

  const denied = await runHook(event("kubectl --context prod-strimzi delete pod x -n kafka"), { KAFKA_SRE_CONFIG: file });
  assert.equal(denied.status, 0, "the answer is the JSON, not an exit code");
  assert.equal(denied.answer.hookEventName, "PreToolUse");
  assert.equal(denied.answer.permissionDecision, "deny");
  assert.match(denied.answer.permissionDecisionReason, /^Kafka SRE write gate: .*prod/);

  assert.equal((await runHook(event("kubectl --context kind-strimzi delete pod x -n kafka"), { KAFKA_SRE_CONFIG: file })).answer.permissionDecision, "ask");
  assert.equal((await runHook(event("kubectl --context kind-lab delete pod x -n kafka"), { KAFKA_SRE_CONFIG: file })).answer.permissionDecision, "ask", "destructive under allow-all");
  assert.equal((await runHook(event("kubectl --context kind-lab annotate pod x a=b -n kafka"), { KAFKA_SRE_CONFIG: file })).stdout, "", "a write under allow-all says nothing");

  // The tool input reaches the gate: a credential in an MCP tool's arguments is refused.
  const tool = (tool_input) => runHook(JSON.stringify({ tool_name: "mcp__schema-registry__get_subjects", tool_input }), { KAFKA_SRE_CONFIG: file });
  assert.equal((await tool({ subject: "orders-value" })).stdout, "");
  assert.equal((await tool({ password: "EXAMPLE" })).answer.permissionDecision, "deny");

  // An allowed call and an unrelated tool say nothing, so Claude Code's own permission rules decide.
  assert.equal((await runHook(event("kubectl --context prod-strimzi get pods -n kafka"), { KAFKA_SRE_CONFIG: file })).stdout, "");
  assert.equal((await runHook(JSON.stringify({ tool_name: "Read", tool_input: { file_path: "x" } }), { KAFKA_SRE_CONFIG: file })).stdout, "");
});

test("the Claude Code hook fails closed on input it cannot read and on a broken config", async () => {
  const garbage = await runHook("not json at all");
  assert.equal(garbage.status, 0);
  assert.equal(garbage.answer.permissionDecision, "deny");
  assert.match(garbage.answer.permissionDecisionReason, /could not decide/);
  assert.equal((await runHook("")).answer.permissionDecision, "deny", "no input");

  const broken = await configFile("{ nope");
  const refused = await runHook(JSON.stringify({ tool_name: "Bash", tool_input: { command: "kubectl get pods" } }), { KAFKA_SRE_CONFIG: broken });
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
