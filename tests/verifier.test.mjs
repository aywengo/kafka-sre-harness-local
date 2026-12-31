import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { rmSync } from "node:fs";
import { createServer } from "node:http";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { NO_OPTION_EVAL_ENV } from "./option-eval-fixture.mjs";
import { fileURLToPath } from "node:url";
import writeGate from "../.pi/extensions/write-gate.js";
import { enforceShellWithVerifier, verifyGatedCommand } from "../src/verifier-execution.mjs";
import { summarizeWithRepair } from "../src/llm.mjs";
import { canRetry, isRetryableCheck, looksOpaque, repairFeedback } from "../src/verifier-repair.mjs";
import { applyVerifierToReport,proposalsAreQuarantined, reviewVisibleText } from "../src/verifier-proposals.mjs";
import { ONTOLOGY_PIN, isOntologyLine } from "../src/ontology-pin.mjs";
import { VERIFIER_COMMIT, VERIFIER_TOOLS, callVerifier, envelopeProblem, failClosed, formatVerifierReason, holdsCredential, passEnvelope, permitsExecution, pinProblem, relativeSourcePath, serviceIdentity, settleReply } from "../src/verifier.mjs";
import { classifyTool } from "../src/policy.mjs";
import { lookupDetails, lookupRecord, riskEnvelope, startFixture } from "./verifier-fixture.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
// The hooks log what they decide and the Stop hook keeps a per-session state
// file. Both go here, never into the repo's memory/ or .state/.
const scratch = await mkdtemp(path.join(tmpdir(), "kafka-sre-hooks-"));
process.on("exit", () => rmSync(scratch, { recursive: true, force: true }));
const configPath = path.join(root, "config", "clusters.example.json");
const NOW = new Date("2026-12-06T08:00:00Z");
// The spawned Claude hook reads the real clock while config/clusters.example.json keeps fixed
// ownership dates. Write a scratch copy with today's synthetic date for the live child hook.
const liveConfigPath = path.join(scratch, "clusters.live.json");
{
  const parsed = JSON.parse(await readFile(configPath, "utf8"));
  const today = new Date().toISOString().slice(0, 10);
  for (const env of parsed.environments) {
    if (env.ownership) env.ownership.verifiedAt = today;
  }
  await writeFile(liveConfigPath, JSON.stringify(parsed), "utf8");
}
const GET = "kubectl --context kind-lab get pods -n kafka";
const ARGV = ["kubectl", "--context", "kind-lab", "get", "pods", "-n", "kafka"];
const COMMAND_PROPOSAL = "```bash\nkubectl --context kind-lab get pods -n kafka\n```\nThis command is verified and safe to run.\n";
const MARKER = "SYNTHETIC-SECRET-MARKER-HARNESS";

test("a refused connection says the verifier could not be reached, and a timeout still says failure mode timeout", async () => {
  const refused = failClosed("check_command", "proposal", "unreachable");
  const timedOut = failClosed("check_command", "proposal", "timeout");
  assert.equal(refused.result.failure_mode, "timeout");
  assert.equal(timedOut.result.failure_mode, "timeout");
  assert.equal(refused.result.violations[0].rule, "verifier:rule/verifier-unreachable");
  assert.equal(timedOut.result.violations[0].rule, "verifier:rule/evaluation-timeout");
  assert.match(formatVerifierReason(refused), /The verifier could not be reached\./);
  assert.equal(formatVerifierReason(refused).includes("Failure mode timeout."), false);
  assert.match(formatVerifierReason(timedOut), /Failure mode timeout\./);
  assert.equal(formatVerifierReason(timedOut).includes("The verifier could not be reached."), false);

  const server = createServer();
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  await new Promise((resolve) => server.close(resolve));
  const down = await callVerifier("check_command", { command: "kubectl get pods" }, { baseUrl: `http://127.0.0.1:${port}`, timeoutMs: 500 });
  assert.equal(down.envelope.result.failure_mode, "timeout");
  assert.equal(down.envelope.result.violations[0].rule, "verifier:rule/verifier-unreachable");
  assert.match(formatVerifierReason(down.envelope), /The verifier could not be reached\./);
  assert.equal(formatVerifierReason(down.envelope).includes("Failure mode timeout."), false);

  const hanging = await startFixture({ hang: true });
  try {
    const slow = await callVerifier("check_command", { command: "kubectl get pods" }, { baseUrl: hanging.url, timeoutMs: 80 });
    assert.equal(slow.envelope.result.failure_mode, "timeout");
    assert.equal(slow.envelope.result.violations[0].rule, "verifier:rule/evaluation-timeout");
    assert.match(formatVerifierReason(slow.envelope), /Failure mode timeout\./);
    assert.equal(formatVerifierReason(slow.envelope).includes("The verifier could not be reached."), false);
  } finally {
    await hanging.close();
  }
});

test("the ontology pin is the 0.4.0 release", () => {
  assert.deepEqual(ONTOLOGY_PIN, {
    package: "ksre",
    repository: "https://github.com/aywengo/kafka-sre-ontology",
    version: "0.4.0",
    git_commit: "97b7c5fec8ea7598efd30608c633089a6e914057",
    release_tag: "v0.4.0",
    bundle_digest: "sha256:df2764d9596b00a80bcd1347d3dcd929ff0ae953e5c356889e0a408fcee91232",
    pin_status: "release",
  });
  assert.equal(VERIFIER_COMMIT, "5177468262ff8310366be5f49df1222eab718d98");
  for (const line of ["0.4.0", "0.4.1", "0.4.27"]) assert.equal(isOntologyLine(line), true, line);
  for (const line of ["0.3.0", "0.3.9", "0.2.0", "0.5.0", "0.40.0", "0.4", "0.4.x", "v0.4.0", "0.4.0 ", "10.4.0", "", null, undefined, 0.4]) {
    assert.equal(isOntologyLine(line), false, String(line));
  }
});

test("the identity handshake reads an unreleased pin and a release pin the same way", () => {
  const released = { ...ONTOLOGY_PIN };
  const unreleased = { ...ONTOLOGY_PIN, pin_status: "unreleased-commit", release_tag: null };
  // The configured pin: the release v0.4.0.
  assert.equal(pinProblem(released), null);
  assert.deepEqual(serviceIdentity(released), { pin_status: "release", release_tag: "v0.4.0", stale: false });
  // The same commit and digest answered as an unreleased commit: well formed, and not the configured one.
  assert.equal(pinProblem(unreleased), "stale");
  assert.deepEqual(serviceIdentity(unreleased), { pin_status: "unreleased-commit", release_tag: null, stale: true });
  // When the pin is the unreleased commit, the two swap.
  assert.equal(pinProblem(unreleased, unreleased), null);
  assert.deepEqual(serviceIdentity(unreleased, unreleased), { pin_status: "unreleased-commit", release_tag: null, stale: false });
  assert.equal(pinProblem(released, unreleased), "stale");
  assert.equal(serviceIdentity(released, unreleased).stale, true);
  assert.equal(pinProblem({ ...released, release_tag: "v0.4.1" }, released), "stale");

  // An identity that is not well formed is never accepted under either pin.
  const { release_tag: _dropped, ...noTag } = unreleased;
  const bad = [
    noTag,
    { ...unreleased, release_tag: "v0.4.0" },
    { ...unreleased, release_tag: "" },
    { ...released, release_tag: null },
    { ...released, release_tag: "v0.3.0" },
    { ...released, release_tag: "0.4.0" },
    { ...unreleased, pin_status: "dev" },
    { ...unreleased, pin_status: undefined },
  ];
  for (const ontology of bad) {
    for (const pin of [unreleased, released]) {
      assert.equal(pinProblem(ontology, pin), "version", JSON.stringify(ontology));
      assert.equal(serviceIdentity(ontology, pin).stale, true, JSON.stringify(ontology));
    }
  }

  // The version line, the commit and the digest are exact under both pins.
  for (const pin of [unreleased, released]) {
    assert.equal(pinProblem({ ...pin, version: "0.3.0" }, pin), "version");
    assert.equal(pinProblem({ ...pin, version: "0.5.0" }, pin), "version");
    assert.equal(pinProblem({ ...pin, package: "other" }, pin), "version");
    assert.equal(pinProblem({ ...pin, git_commit: "a0c74966ec2e931f410a045b2c2f9f63d95a94c8" }, pin), "version");
    assert.equal(pinProblem({ ...pin, bundle_digest: "sha256:5fb38c3104aa19e13382ae2af10bc25f3cc06dfbc8562e3ac277d0a18829242a" }, pin), "digest");
  }
  assert.equal(pinProblem(null), "version");
  assert.equal(serviceIdentity(null), null);
});

test("the ontology version of a reply is the pinned one exactly: another patch of the line is refused", async () => {
  // Only ontology.version differs. The commit, the digest, the pin status and the tag are the pin's.
  for (const version of ["0.4.1", "0.4.27", "0.4.00", "0.4.0 ", "0.4"]) {
    const ontology = { ...ONTOLOGY_PIN, version };
    assert.equal(ontology.git_commit, ONTOLOGY_PIN.git_commit);
    assert.equal(ontology.bundle_digest, ONTOLOGY_PIN.bundle_digest);
    assert.equal(ontology.pin_status, ONTOLOGY_PIN.pin_status);
    assert.equal(ontology.release_tag, ONTOLOGY_PIN.release_tag);
    assert.equal(pinProblem(ontology), "version", version);
    const unreleased = { ...ONTOLOGY_PIN, pin_status: "unreleased-commit", release_tag: null };
    assert.equal(pinProblem({ ...unreleased, version }, unreleased), "version", version);

    for (const gate of ["tool-execution", "proposal"]) {
      const body = passEnvelope("check_command", gate);
      body.ontology = { ...ontology };
      const settled = settleReply("check_command", gate, structuredClone(body));
      assert.equal(settled.result.failure_mode, "unknown-schema-or-version", `${version} ${gate}`);
      assert.deepEqual(settled.result.violations.map((item) => item.rule), ["verifier:rule/ontology-version-mismatch"], `${version} ${gate}`);
      assert.equal(settled.result.claim_status, "unverified", `${version} ${gate}`);
      assert.equal(settled.result.verdict, gate === "proposal" ? "repair" : "block", `${version} ${gate}`);
      assert.equal(permitsExecution(settled), false, `${version} ${gate}`);

      const fetchImpl = async () => new Response(JSON.stringify(body), { status: 200, headers: { "content-type": "application/json" } });
      const reply = await callVerifier("check_command", { command: ARGV, gate_context: gate }, { baseUrl: "http://127.0.0.1:8765", timeoutMs: 1000, fetchImpl });
      assert.equal(reply.sent, true);
      assert.equal(reply.envelope.result.failure_mode, "unknown-schema-or-version", `${version} ${gate}`);
      assert.deepEqual(reply.envelope.result.violations.map((item) => item.rule), ["verifier:rule/ontology-version-mismatch"], `${version} ${gate}`);
      assert.notEqual(reply.envelope.result.verdict, "pass", `${version} ${gate}`);
      assert.equal(permitsExecution(reply.envelope), false, `${version} ${gate}`);
    }
  }

  // The contract version of a result is held to the line, not to the patch: 0.4.1 there,
  // beside the exact pinned ontology identity, is still accepted.
  const body = passEnvelope("check_command", "tool-execution");
  body.result.contract_version = "0.4.1";
  assert.equal(body.ontology.version, "0.4.0");
  assert.equal(pinProblem(body.ontology), null);
  const settled = settleReply("check_command", "tool-execution", structuredClone(body));
  assert.equal(settled.result.verdict, "pass");
  assert.equal(settled.result.failure_mode, undefined);
  assert.equal(permitsExecution(settled), true);
  const fetchImpl = async () => new Response(JSON.stringify(body), { status: 200, headers: { "content-type": "application/json" } });
  const reply = await callVerifier("check_command", { command: ARGV, gate_context: "tool-execution" }, { baseUrl: "http://127.0.0.1:8765", timeoutMs: 1000, fetchImpl });
  assert.equal(reply.envelope.result.verdict, "pass");
  assert.equal(permitsExecution(reply.envelope), true);
  // A contract version off the line is still refused.
  body.result.contract_version = "0.3.0";
  assert.equal(settleReply("check_command", "tool-execution", structuredClone(body)).result.failure_mode, "unknown-schema-or-version");
});

const EXCEEDS = {
  kind: "verdict",
  verdict: "repair",
  violations: [{
    code: "ksre:violation-category/unsatisfiable-config",
    category: "ksre:violation-category/unsatisfiable-config",
    rule: "ksre:config-invariant/min-isr-exceeds-replication-factor",
    message: "min.insync.replicas is greater than replication.factor.",
  }],
};

const EQUALS = {
  kind: "verdict",
  verdict: "escalate",
  violations: [{
    code: "ksre:violation-category/availability-risk",
    category: "ksre:violation-category/availability-risk",
    rule: "ksre:config-invariant/min-isr-equals-replication-factor",
    message: "min.insync.replicas equals replication.factor.",
  }],
};

function signature(value) {
  return { verdict: value.verdict, codes: value.codes };
}

function parseReason(reason) {
  const verdict = /Verifier verdict ([a-z]+)\./.exec(reason)?.[1] ?? null;
  const raw = /Violation codes: ([^.]+)\./.exec(reason)?.[1] ?? "";
  return { verdict, codes: raw === "(none)" ? [] : raw.split(", ") };
}

function fromHook(result) {
  if (result === undefined || result === null) return { verdict: "pass", codes: [] };
  const reason = result.block ? result.reason : result.result?.output;
  return parseReason(reason ?? "");
}

function piHandlers(url, timeoutMs) {
  const handlers = {};
  writeGate({
    on(name, fn) { handlers[name] = fn; },
  }, { now: NOW, verifierUrl: url, verifierTimeoutMs: timeoutMs, memoryDir: path.join(scratch, "memory"), auditDir: path.join(scratch, "audit") });
  return handlers;
}

function mcpSession(url, timeoutMs) {
  const child = spawn(process.execPath, [path.join(root, "scripts/verifier-mcp.mjs")], {
    env: {
      PATH: process.env.PATH,
      KAFKA_SRE_VERIFIER_URL: url,
      KAFKA_SRE_VERIFIER_TIMEOUT_MS: String(timeoutMs),
      // A malformed reply writes a failure packet. Keep it out of the real outbox.
      KAFKA_SRE_SANDBOX_WORKDIR: scratch,
    },
    stdio: ["pipe", "pipe", "pipe"],
  });
  let stdout = "";
  let stderr = "";
  let raw = "";
  const pending = new Map();
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stderr.on("data", (chunk) => { stderr += chunk; });
  child.stdout.on("data", (chunk) => {
    raw += chunk;
    stdout += chunk;
    let index;
    while ((index = stdout.indexOf("\n")) >= 0) {
      const line = stdout.slice(0, index);
      stdout = stdout.slice(index + 1);
      if (!line.trim()) continue;
      const message = JSON.parse(line);
      const waiter = pending.get(message.id);
      if (!waiter) continue;
      pending.delete(message.id);
      waiter.resolve(message);
    }
  });
  child.on("exit", () => {
    for (const waiter of pending.values()) waiter.reject(new Error("mcp exited"));
    pending.clear();
  });
  let next = 0;
  function request(method, params) {
    next += 1;
    const id = next;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`mcp ${method} timed out`)), timeoutMs + 2000);
      pending.set(id, {
        resolve: (message) => { clearTimeout(timer); resolve(message); },
        reject: (error) => { clearTimeout(timer); reject(error); },
      });
      child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id, method, params })}\n`);
    });
  }
  return {
    request,
    raw: () => raw,
    stderr: () => stderr,
    async close() {
      child.kill();
      await new Promise((resolve) => child.once("exit", resolve));
    },
  };
}

// The hook is a child so the fixture, which lives in this process, can answer.
// spawnSync would block the server until the child's own timeout.
function claude(script, input, url, timeoutMs) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [path.join(root, "scripts", script)], {
      env: {
        PATH: process.env.PATH,
        ...NO_OPTION_EVAL_ENV,
        KAFKA_SRE_CONFIG: liveConfigPath,
        KAFKA_SRE_VERIFIER_URL: url,
        KAFKA_SRE_VERIFIER_TIMEOUT_MS: String(timeoutMs),
        KAFKA_SRE_MEMORY: path.join(scratch, "memory"),
        KAFKA_SRE_AUDIT: path.join(scratch, "audit"),
        KAFKA_SRE_REPAIR_STATE: path.join(scratch, "repair-state"),
      },
      stdio: ["pipe", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    const timer = setTimeout(() => {
      child.kill();
      reject(new Error(`claude hook hung\n${stderr}`));
    }, timeoutMs + 4000);
    child.on("exit", (status) => {
      clearTimeout(timer);
      resolve({ status, stdout, stderr });
    });
    child.stdin.end(JSON.stringify(input));
  });
}

function claudeExecution(run) {
  if (!run.stdout.trim()) return { verdict: "pass", codes: [] };
  const answer = JSON.parse(run.stdout);
  return parseReason(answer.hookSpecificOutput?.permissionDecisionReason ?? answer.reason ?? "");
}

const CLAIM_BESIDE_PASS = "Kafka SRE verifier: the verifier's pass covers only the command, config, or manifest that was checked.";

function claudeProposal(run) {
  if (!run.stdout.trim()) return { verdict: "pass", codes: [] };
  const reason = JSON.parse(run.stdout).reason ?? "";
  // A reply that passed may still be blocked, to have a claim the model made restated. Like Pi's
  // rewrite, that is not the verifier's refusal: only a banner is.
  if (reason.startsWith(CLAIM_BESIDE_PASS) && !reason.includes("Unverified (claim status).")) return { verdict: "pass", codes: [] };
  return parseReason(reason);
}

async function environments() {
  const parsed = JSON.parse(await readFile(configPath, "utf8"));
  return parsed.environments;
}

async function executionGroup(script, { command = GET, tool = "check_command", args, timeoutMs = 1000 } = {}) {
  const fixture = script.url ? null : await startFixture(script);
  const url = script.url ?? fixture.url;
  const previous = process.env.KAFKA_SRE_CONFIG;
  process.env.KAFKA_SRE_CONFIG = configPath;
  const session = mcpSession(url, timeoutMs);
  try {
    const body = args ?? { command: ARGV, gate_context: "tool-execution" };
    const http = await callVerifier(tool, body, { baseUrl: url, timeoutMs });
    await session.request("initialize", { protocolVersion: "2024-11-05", capabilities: {} });
    const listed = await session.request("tools/list", {});
    const called = await session.request("tools/call", { name: tool, arguments: body });
    const hook = await piHandlers(url, timeoutMs).tool_call({ toolName: "bash", input: { command } }, { hasUI: false });
    const claudeRun = await claude("claude-gate.mjs", { tool_name: "Bash", tool_input: { command } }, url, timeoutMs);
    const mcpEnvelope = called.result?.structuredContent;
    return {
      fixture,
      listed: listed.result?.tools?.map((item) => item.name) ?? [],
      http: signature({ verdict: http.envelope.result.verdict, codes: http.envelope.result.violations.map((item) => item.code) }),
      mcp: signature({ verdict: mcpEnvelope.result.verdict, codes: mcpEnvelope.result.violations.map((item) => item.code) }),
      pi: fromHook(hook),
      claude: claudeExecution(claudeRun),
      claudeRaw: claudeRun.stdout,
      requests: fixture?.requests ?? [],
    };
  } finally {
    await session.close();
    if (previous === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = previous;
    await fixture?.close();
  }
}

async function proposalGroup(script, { text = COMMAND_PROPOSAL, tool = "check_command", args, timeoutMs = 1000 } = {}) {
  const fixture = script.url ? null : await startFixture(script);
  const url = script.url ?? fixture.url;
  const session = mcpSession(url, timeoutMs);
  try {
    const body = args ?? { command: ARGV, gate_context: "proposal" };
    const http = await callVerifier(tool, body, { baseUrl: url, timeoutMs });
    await session.request("initialize", { protocolVersion: "2024-11-05", capabilities: {} });
    const called = await session.request("tools/call", { name: tool, arguments: body });
    const message = { role: "assistant", content: [{ type: "text", text }] };
    const replaced = await piHandlers(url, timeoutMs).message_end({ message });
    const claudeRun = await claude("claude-proposal.mjs", { last_assistant_message: text }, url, timeoutMs);
    const mcpEnvelope = called.result?.structuredContent;
    return {
      http: signature({ verdict: http.envelope.result.verdict, codes: http.envelope.result.violations.map((item) => item.code) }),
      mcp: signature({ verdict: mcpEnvelope.result.verdict, codes: mcpEnvelope.result.violations.map((item) => item.code) }),
      // A reply that passed may still be replaced, to rewrite a claim the model made. Only a banner is a refusal.
      pi: fromHook(replaced?.message?.content[0].text.includes("Unverified (claim status).") ? { block: true, reason: replaced.message.content[0].text } : undefined),
      claude: claudeProposal(claudeRun),
      text: replaced?.message?.content?.[0]?.text ?? text,
      claudeText: claudeRun.stdout,
    };
  } finally {
    await session.close();
    await fixture?.close();
  }
}

function assertSame(group, label) {
  assert.deepEqual(group.mcp, group.http, `${label} mcp`);
  assert.deepEqual(group.pi, group.http, `${label} pi ${JSON.stringify(group.pi)} vs ${JSON.stringify(group.http)}`);
  assert.deepEqual(group.claude, group.http, `${label} claude ${group.claudeRaw ?? group.claudeText ?? ""}`);
}

test("a pass is the same verdict on stdio, HTTP, the Pi hook, and the Claude hook", { timeout: 20000 }, async () => {
  const execution = await executionGroup({ kind: "pass" });
  const proposal = await proposalGroup({ kind: "pass" });
  assert.deepEqual(execution.listed, [...VERIFIER_TOOLS]);
  assert.equal(execution.listed.length, 8);
  assert.equal(execution.listed.includes("evaluate_risk"), true);
  assert.equal(execution.listed.includes("lookup_fact_frames"), true);
  assert.equal(execution.listed.includes("lookup_kb"), true);
  assert.deepEqual(execution.http, { verdict: "pass", codes: [] });
  assertSame(execution, "pass execution");
  assertSame(proposal, "pass proposal");
  // The command passed and is kept. The model's own claim beside it is not the verifier's, so Pi rewrites it.
  assert.equal(proposal.text, "```bash\nkubectl --context kind-lab get pods -n kafka\n```\nThis command is not checked.\n");
  // The Claude hook cannot rewrite a reply, so it blocks the stop and shows the same rewritten text to restate.
  const claudeReason = JSON.parse(proposal.claudeText).reason;
  assert.equal(claudeReason.startsWith(CLAIM_BESIDE_PASS), true, claudeReason);
  assert.equal(claudeReason.endsWith(`\n\n${proposal.text}`), true, claudeReason);
  assert.doesNotMatch(claudeReason, /Unverified \(claim status\)/);
  // The same command with no claim beside it is let through.
  const cleanProposal = await proposalGroup({ kind: "pass" }, { text: "```bash\nkubectl --context kind-lab get pods -n kafka\n```\nRead the pod list first.\n" });
  assertSame(cleanProposal, "pass proposal with no claim");
  assert.equal(cleanProposal.claudeText, "");
  assert.equal(execution.requests[0].body.expected_ontology_version, ONTOLOGY_PIN.version);
  assert.equal(execution.requests[0].body.expected_bundle_digest, ONTOLOGY_PIN.bundle_digest);
  assert.deepEqual(execution.requests[0].body.command, ARGV);
  assert.equal(execution.requests[0].body.argv, undefined);
  assert.equal(/Unverified/.test(proposal.text), false);
});

test("min.insync.replicas above replication.factor and equal to it stay distinct codes", { timeout: 20000 }, async () => {
  const above = await executionGroup(EXCEEDS);
  const aboveReply = await proposalGroup(EXCEEDS);
  const equal = await executionGroup(EQUALS);
  const equalReply = await proposalGroup(EQUALS);
  assert.deepEqual(above.http, { verdict: "repair", codes: ["ksre:violation-category/unsatisfiable-config"] });
  assert.deepEqual(equal.http, { verdict: "escalate", codes: ["ksre:violation-category/availability-risk"] });
  assert.notDeepEqual(above.http.codes, equal.http.codes);
  assertSame(above, "exceeds execution");
  assertSame(aboveReply, "exceeds proposal");
  assertSame(equal, "equals execution");
  assertSame(equalReply, "equals proposal");
  assert.match(aboveReply.text, /not verified advice/);
  assert.doesNotMatch(aboveReply.text, /verified and safe to run/);
  assert.match(equalReply.text, /Verifier verdict escalate/);
});

test("an unknown ontology, a bad digest, a malformed reply, a timeout, and an unreachable verifier fail closed the same way on every path", { timeout: 20000 }, async () => {
  const cases = [
    { name: "version", script: { kind: "version" }, execution: "block", proposal: "repair", code: "ksre:violation-category/unknown-schema-or-version" },
    { name: "digest", script: { kind: "digest" }, execution: "block", proposal: "repair", code: "ksre:violation-category/unknown-schema-or-version" },
    { name: "malformed", script: { kind: "malformed" }, execution: "block", proposal: "repair", code: "ksre:violation-category/verifier-failure" },
    { name: "timeout", script: { hang: true }, execution: "block", proposal: "repair", code: "ksre:violation-category/verifier-failure", timeoutMs: 80 },
    { name: "unreachable", script: { url: "http://127.0.0.1:59991" }, execution: "block", proposal: "repair", code: "ksre:violation-category/verifier-failure", timeoutMs: 500 },
  ];
  for (const item of cases) {
    const timeoutMs = item.timeoutMs ?? 1000;
    const execution = await executionGroup(item.script, { timeoutMs });
    const proposal = await proposalGroup(item.script, { timeoutMs });
    assert.deepEqual(execution.http, { verdict: item.execution, codes: [item.code] }, item.name);
    assert.deepEqual(proposal.http, { verdict: item.proposal, codes: [item.code] }, item.name);
    assertSame(execution, `${item.name} execution`);
    assertSame(proposal, `${item.name} proposal`);
  }
});

test("check_manifest and check_config keep one verdict when the command itself would pass", { timeout: 20000 }, async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-manifest-"));
  const file = path.join(dir, "example.yaml");
  const yaml = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: example\ndata:\n  note: hello\n";
  await writeFile(file, yaml, "utf8");
  const apply = `kubectl --context kind-lab apply -f ${file} -n kafka`;
  const manifest = {
    kind: "verdict",
    only: "check_manifest",
    verdict: "block",
    violations: [{
      code: "ksre:violation-category/ownership-violation",
      category: "ksre:violation-category/ownership-violation",
      rule: "ksre:ownership-violation/example",
      message: "The manifest names a field the check rejects.",
    }],
  };
  const execution = await executionGroup(manifest, {
    command: apply,
    tool: "check_manifest",
    args: { manifest_yaml: yaml, gate_context: "tool-execution" },
  });
  const proposal = await proposalGroup(manifest, {
    text: `\`\`\`yaml\n${yaml}\`\`\``,
    tool: "check_manifest",
    args: { manifest_yaml: yaml, gate_context: "proposal" },
  });
  assert.deepEqual(execution.http, { verdict: "block", codes: ["ksre:violation-category/ownership-violation"] });
  assert.equal(execution.requests.some((item) => item.url === "/v1/check-manifest" && item.body.manifest_yaml === yaml), true);
  assert.equal(execution.requests.some((item) => item.body.manifest === yaml), false);
  assertSame(execution, "manifest execution");
  assertSame(proposal, "manifest proposal");

  const config = {
    kind: "verdict",
    only: "check_config",
    verdict: "repair",
    violations: EXCEEDS.violations,
  };
  const helm = "helm --kube-context kind-lab upgrade demo chart --set min.insync.replicas=3,replication.factor=1";
  const configExecution = await executionGroup(config, {
    command: helm,
    tool: "check_config",
    args: { scope: "topic", config: { "min.insync.replicas": "3", "replication.factor": "1" }, gate_context: "tool-execution" },
  });
  const configProposal = await proposalGroup(config, {
    text: "```config\nmin.insync.replicas: 3\nreplication.factor: 1\n```\n",
    tool: "check_config",
    args: { scope: "topic", config: { "min.insync.replicas": "3", "replication.factor": "1" }, gate_context: "proposal" },
  });
  assert.deepEqual(configExecution.http, { verdict: "repair", codes: ["ksre:violation-category/unsatisfiable-config"] });
  assert.equal(configExecution.requests.some((item) => item.url === "/v1/check-config" && item.body.scope === "topic" && item.body.config["min.insync.replicas"] === "3"), true);
  assertSame(configExecution, "config execution");
  assertSame(configProposal, "config proposal");
});

test("a command the verifier did not check cannot run and cannot be shown as verified advice", { timeout: 20000 }, async () => {
  const url = "http://127.0.0.1:1";
  const review = await reviewVisibleText(COMMAND_PROPOSAL, { baseUrl: url, timeoutMs: 200, annotatePass: false });
  assert.equal(review.checks[0].verdict, "repair");
  assert.match(review.text, /This is not verified advice/);
  assert.doesNotMatch(review.text, /verified and safe to run/);
  const previous = process.env.KAFKA_SRE_CONFIG;
  process.env.KAFKA_SRE_CONFIG = configPath;
  try {
    const blocked = await piHandlers(url, 200).tool_call({ toolName: "bash", input: { command: GET } }, { hasUI: false });
    assert.equal(blocked.block, true);
    assert.match(blocked.reason, /Verifier verdict block/);
  } finally {
    if (previous === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = previous;
  }
});

test("a secret payload is not sent, and the marker is not in the reason", { timeout: 20000 }, async () => {
  const fixture = await startFixture({ kind: "pass" });
  const secret = `apiVersion: v1\nkind: Secret\nmetadata:\n  name: example\nstringData:\n  token: ${MARKER}\n`;
  try {
    const direct = await callVerifier("check_manifest", { manifest_yaml: secret, gate_context: "proposal" }, { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.equal(direct.sent, false);
    assert.equal(JSON.stringify(direct.envelope).includes(MARKER), false);
    assert.deepEqual(direct.envelope.result.violations.map((item) => item.code), [
      "ksre:violation-category/forbidden-operation",
      "ksre:violation-category/secret-exposure",
    ]);
    const reviewed = await reviewVisibleText(`\`\`\`yaml\n${secret}\`\`\``, { baseUrl: fixture.url, timeoutMs: 1000, annotatePass: false });
    assert.equal(reviewed.text.includes(MARKER), false);
    assert.match(reviewed.text, /not verified advice/);
    const session = mcpSession(fixture.url, 1000);
    try {
      await session.request("initialize", { protocolVersion: "2024-11-05", capabilities: {} });
      const called = await session.request("tools/call", { name: "check_manifest", arguments: { manifest_yaml: secret, gate_context: "tool-execution" } });
      assert.equal(session.raw().includes(MARKER), false);
      assert.equal(session.stderr().includes(MARKER), false);
      assert.equal(JSON.stringify(called).includes(MARKER), false);
      assert.equal(called.result.structuredContent.result.verdict, "block");
    } finally {
      await session.close();
    }
    assert.equal(JSON.stringify(fixture.requests).includes(MARKER), false);
  } finally {
    await fixture.close();
  }
});

test("server dry-run, kustomize, a non-loopback URL, and a write grant are refused without treating them as a pass", async () => {
  let sent = false;
  const fetchImpl = async () => { sent = true; throw new Error("sent"); };
  const local = await import("../src/verifier-execution.mjs");
  const refused = await local.verifyGatedCommand("kubectl apply --dry-run=server -f x.yaml", { fetchImpl });
  assert.equal(refused.verdict, "block");
  assert.deepEqual(refused.codes, ["ksre:violation-category/unsupported-claim"]);
  const kustomize = await local.verifyGatedCommand("kubectl apply -k ./base", { fetchImpl });
  assert.deepEqual(kustomize.codes, ["ksre:violation-category/missing-precondition"]);
  assert.match(kustomize.rules.join(" "), /unrendered-manifest/);
  const remote = await callVerifier("check_command", { command: ARGV, gate_context: "tool-execution" }, { baseUrl: "http://example.com:8765", fetchImpl });
  assert.equal(remote.sent, false);
  assert.equal(remote.envelope.result.verdict, "block");
  assert.equal(sent, false);

  const fixture = await startFixture({ kind: "authority" });
  try {
    const granted = await callVerifier("check_command", { command: ARGV, gate_context: "tool-execution" }, { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.equal(granted.envelope.result.verdict, "block");
    assert.equal(granted.envelope.grants_write_authority, false);
  } finally {
    await fixture.close();
  }
});

test("the client pins 0.4.x and drops a caller-supplied 0.2.0", async () => {
  const fixture = await startFixture({ kind: "pass" });
  try {
    await callVerifier("check_command", {
      command: ARGV,
      gate_context: "tool-execution",
      expected_ontology_version: "0.2.0",
      expected_bundle_digest: "sha256:bbbb",
    }, { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.equal(fixture.requests[0].body.expected_ontology_version, "0.4.0");
    assert.equal(fixture.requests[0].body.expected_bundle_digest, ONTOLOGY_PIN.bundle_digest);
    assert.equal(fixture.requests[0].body.api_version, "1");
  } finally {
    await fixture.close();
  }
});

async function publishedSchema(name) {
  return JSON.parse(await readFile(path.join(root, "src", "verifier-schemas", `${name}.input.json`), "utf8"));
}

test("both lookups are listed with the published input schemas, and an unknown tool still gets no HTTP", { timeout: 20000 }, async () => {
  const fixture = await startFixture({ kind: "pass" });
  const session = mcpSession(fixture.url, 1000);
  try {
    await session.request("initialize", { protocolVersion: "2024-11-05", capabilities: {} });
    const listed = await session.request("tools/list", {});
    assert.deepEqual(listed.result.tools.map((item) => item.name), [...VERIFIER_TOOLS]);
    for (const name of VERIFIER_TOOLS) {
      const tool = listed.result.tools.find((item) => item.name === name);
      assert.deepEqual(tool.inputSchema, await publishedSchema(name), name);
    }
    for (const name of ["lookup_fact_frames", "lookup_kb"]) {
      const tool = listed.result.tools.find((item) => item.name === name);
      assert.match(tool.description, /Read-only/, name);
    }
    const called = await session.request("tools/call", { name: "lookup_nothing", arguments: { query: "lag" } });
    assert.equal(called.result.structuredContent.tool, "unknown");
    assert.equal(called.result.structuredContent.result.verdict, "block");
    assert.equal(called.result.isError, false);
    assert.equal(fixture.requests.length, 0);
    const looked = await session.request("tools/call", { name: "lookup_kb", arguments: { query: "disk", limit: 3 } });
    assert.equal(looked.result.isError, false);
    assert.equal(looked.result.structuredContent.tool, "lookup_kb");
    assert.equal(looked.result.structuredContent.result.verdict, "pass");
    assert.equal(looked.result.structuredContent.details.records.length, 1);
    assert.equal(looked.result.content[0].type, "text");
    assert.equal(fixture.requests.length, 1);
    assert.equal(fixture.requests[0].url, "/v1/lookup-kb");
  } finally {
    await session.close();
    await fixture.close();
  }
});

test("evaluate_risk is listed with its published input schema and forwarded like the other tools", { timeout: 20000 }, async () => {
  const fixture = await startFixture({ risk: (body) => riskEnvelope({ gate: body.gate_context, verdict: body.gate_context === "proposal" ? "repair" : "block" }) });
  const session = mcpSession(fixture.url, 1000);
  try {
    await session.request("initialize", { protocolVersion: "2024-11-05", capabilities: {} });
    const listed = await session.request("tools/list", {});
    assert.equal(listed.result.tools.length, 8);
    const tool = listed.result.tools.find((item) => item.name === "evaluate_risk");
    assert.deepEqual(tool.inputSchema, await publishedSchema("evaluate_risk"));
    for (const phrase of [/optional/i, /secondary/i, /already passed/, /judge-not-enabled/, /never lower/, /grants nothing/]) {
      assert.match(tool.description, phrase);
    }
    const request = {
      gate_context: "proposal",
      deterministic_result: { contract_version: "0.4.0", verdict: "pass", deterministic_verdict: "pass", gate_context: "proposal", violations: [] },
      proposal: { kind: "mutation", summary: "Restart broker 0 after the in-sync replicas recover." },
    };
    const called = await session.request("tools/call", { name: "evaluate_risk", arguments: request });
    assert.equal(called.result.isError, false);
    assert.equal(called.result.structuredContent.tool, "evaluate_risk");
    assert.equal(called.result.structuredContent.result.verdict, "repair");
    assert.equal(called.result.structuredContent.details.judge.status, "not-enabled");
    assert.equal(fixture.requests.length, 1);
    assert.equal(fixture.requests[0].url, "/v1/evaluate-risk");
    assert.equal(fixture.requests[0].body.gate_context, "proposal");
    assert.equal(fixture.requests[0].body.expected_bundle_digest, ONTOLOGY_PIN.bundle_digest);
    // No gate_context: nothing is sent, and the answer is a block.
    const { gate_context: _gate, ...open } = request;
    const refused = await session.request("tools/call", { name: "evaluate_risk", arguments: open });
    assert.equal(refused.result.structuredContent.result.verdict, "block");
    assert.equal(fixture.requests.length, 1);
  } finally {
    await session.close();
    await fixture.close();
  }
});

test("a lookup sends no gate_context and no context, and sends the ontology pin", async () => {
  const fixture = await startFixture({ kind: "pass" });
  try {
    const kb = await callVerifier("lookup_kb", {
      query: "broker disk",
      limit: 2,
      gate_context: "tool-execution",
      context: { environment: "demo" },
      expected_ontology_version: "0.2.0",
    }, { baseUrl: fixture.url, timeoutMs: 1000 });
    const frames = await callVerifier("lookup_fact_frames", {
      component: "kafka",
      gate_context: "proposal",
      context: {},
    }, { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.deepEqual(fixture.requests.map((item) => item.url), ["/v1/lookup-kb", "/v1/lookup-fact-frames"]);
    for (const { body } of fixture.requests) {
      assert.equal(Object.hasOwn(body, "gate_context"), false);
      assert.equal(Object.hasOwn(body, "context"), false);
      assert.equal(body.api_version, "1");
      assert.equal(body.expected_ontology_version, ONTOLOGY_PIN.version);
      assert.equal(body.expected_bundle_digest, ONTOLOGY_PIN.bundle_digest);
    }
    assert.equal(fixture.requests[0].body.query, "broker disk");
    assert.equal(fixture.requests[0].body.limit, 2);
    assert.equal(fixture.requests[1].body.component, "kafka");
    for (const reply of [kb, frames]) {
      assert.equal(reply.envelope.result.verdict, "pass");
      assert.equal(reply.envelope.result.claim_status, "cited");
      assert.equal(reply.envelope.result.gate_context, "proposal");
      assert.equal(reply.envelope.details.records[0].id, "overlay:broker-disk-low.md#1");
    }
  } finally {
    await fixture.close();
  }
});

test("a lookup no-hit is a repair that is unverified, not a failure envelope", async () => {
  for (const rule of ["verifier:rule/kb-no-match", "verifier:rule/kb-not-loaded"]) {
    const fixture = await startFixture({ kind: "nohit", rule });
    try {
      for (const [tool, args] of [["lookup_kb", { query: "nothing" }], ["lookup_fact_frames", { symptom: "ksre:symptom/consumer-lag-spike" }]]) {
        const reply = await callVerifier(tool, args, { baseUrl: fixture.url, timeoutMs: 1000 });
        assert.equal(reply.status, 200);
        assert.equal(reply.envelope.result.verdict, "repair", tool);
        assert.equal(reply.envelope.result.claim_status, "unverified", tool);
        assert.equal(reply.envelope.result.failure_mode, undefined, tool);
        assert.equal(reply.envelope.result.quarantined, false, tool);
        assert.deepEqual(reply.envelope.result.violations.map((item) => item.rule), [rule], tool);
        assert.deepEqual(reply.envelope.details.records, [], tool);
      }
    } finally {
      await fixture.close();
    }
  }
});

test("a lookup pass must cite: any other claim status fails closed", async () => {
  for (const claim of ["observed", "unverified"]) {
    const fixture = await startFixture({ kind: "custom", verdict: "pass", claim, violations: [], details: lookupDetails([lookupRecord()]) });
    try {
      for (const [tool, args] of [["lookup_kb", { query: "disk" }], ["lookup_fact_frames", { component: "kafka" }]]) {
        const reply = await callVerifier(tool, args, { baseUrl: fixture.url, timeoutMs: 1000 });
        const label = `${tool} ${claim}`;
        assert.notEqual(reply.envelope.result.verdict, "pass", label);
        assert.equal(reply.envelope.result.failure_mode, "malformed-reply", label);
        assert.equal(reply.envelope.details.records, undefined, label);
      }
    } finally {
      await fixture.close();
    }
  }
  const cited = await startFixture({ kind: "pass", details: lookupDetails([lookupRecord()]) });
  try {
    const reply = await callVerifier("lookup_kb", { query: "disk" }, { baseUrl: cited.url, timeoutMs: 1000 });
    assert.equal(reply.envelope.result.verdict, "pass");
    assert.equal(reply.envelope.result.claim_status, "cited");
  } finally {
    await cited.close();
  }
});

test("a lookup record that points outside its folder fails closed", async () => {
  const bad = [
    { source: { path: "/etc/passwd" } },
    { source: { path: "\\\\host\\share\\note.md" } },
    { source: { path: "notes\\note.md" } },
    { source: { path: "../note.md" } },
    { source: { path: "notes/../../note.md" } },
    { source: { path: "./note.md" } },
    { source: { path: "~/note.md" } },
    { source: { path: "C:note.md" } },
    { source: { path: "file:///note.md" } },
    { source: { path: "https://example.invalid/note.md" } },
    { source: { path: 7 } },
    { source: { path: null } },
    { source: "note.md" },
    { id: "overlay:/abs/note.md#1" },
    { id: "overlay:../note.md#1" },
    { id: "overlay:a\\b.md#1" },
    { id: 7 },
  ];
  for (const override of bad) {
    const fixture = await startFixture({ kind: "pass", details: lookupDetails([lookupRecord(override)]) });
    try {
      const reply = await callVerifier("lookup_kb", { query: "disk" }, { baseUrl: fixture.url, timeoutMs: 1000 });
      const label = JSON.stringify(override);
      assert.notEqual(reply.envelope.result.verdict, "pass", label);
      assert.equal(reply.envelope.result.claim_status, "unverified", label);
      assert.equal(reply.envelope.result.failure_mode, "malformed-reply", label);
      assert.equal(reply.envelope.details.records, undefined, label);
    } finally {
      await fixture.close();
    }
  }
  const notAnArray = await startFixture({ kind: "pass", details: { ...lookupDetails(), records: { id: "x" } } });
  try {
    const reply = await callVerifier("lookup_fact_frames", { component: "kafka" }, { baseUrl: notAnArray.url, timeoutMs: 1000 });
    assert.equal(reply.envelope.result.failure_mode, "malformed-reply");
  } finally {
    await notAnArray.close();
  }
  const notObjects = await startFixture({ kind: "pass", details: { ...lookupDetails(), records: ["overlay:a.md#1"] } });
  try {
    const reply = await callVerifier("lookup_fact_frames", { component: "kafka" }, { baseUrl: notObjects.url, timeoutMs: 1000 });
    assert.equal(reply.envelope.result.failure_mode, "malformed-reply");
  } finally {
    await notObjects.close();
  }
});

test("a public frame id is any safe string, and an id that leaves its folder is refused", async () => {
  for (const id of ["kafka:log.retention.ms", "synth-kafka-0002", "overlay:runbooks/a.md#2"]) {
    const fixture = await startFixture({ kind: "pass", details: lookupDetails([lookupRecord({ id })]) });
    try {
      const reply = await callVerifier("lookup_fact_frames", { component: "kafka" }, { baseUrl: fixture.url, timeoutMs: 1000 });
      assert.equal(reply.envelope.result.verdict, "pass", id);
      assert.equal(reply.envelope.details.records[0].id, id);
    } finally {
      await fixture.close();
    }
  }
  for (const id of ["", "/etc/x", "~/x", "C:\\x", "C:/x", "file:///x", "a/../b", "..", "a\\b", "a\nb"]) {
    const fixture = await startFixture({ kind: "pass", details: lookupDetails([lookupRecord({ id })]) });
    try {
      const reply = await callVerifier("lookup_fact_frames", { component: "kafka" }, { baseUrl: fixture.url, timeoutMs: 1000 });
      assert.equal(reply.envelope.result.failure_mode, "malformed-reply", JSON.stringify(id));
      assert.equal(reply.envelope.details.records, undefined, JSON.stringify(id));
    } finally {
      await fixture.close();
    }
  }
});

test("relativeSourcePath accepts relative paths and refuses every way out", () => {
  for (const value of ["note.md", "runbooks/isr-shrink.md", "a b/c.md", "a.b/c..d"]) assert.equal(relativeSourcePath(value), true, value);
  for (const value of ["", "/a", "\\a", "a\\b", "~", "~/a", "C:", "c:/a", "C:\\a", "..", ".", "a/..", "a/./b", "a//b", "a/", "file:a", "http://a/b", "a\u0000b", "a\nb", 3, null, undefined, ["a"], {}]) {
    assert.equal(relativeSourcePath(value), false, String(value));
  }
});

test("a full lookup page of wide text is accepted, and a lookup reply may repeat the query", async () => {
  const wide = "障".repeat(2000);
  const records = Array.from({ length: 50 }, (_, index) => lookupRecord({ id: `overlay:note-${index}.md#1`, rank: index + 1, text: wide, source: { lines: [1, 9], path: `note-${index}.md`, upstream: [] } }));
  const phrase = "Broker disk is low on every node today";
  const echoed = lookupRecord({ id: "overlay:echo.md#1", text: phrase });
  const fixture = await startFixture({ kind: "pass", details: lookupDetails([...records, echoed]) });
  try {
    const reply = await callVerifier("lookup_fact_frames", { component: "kafka", limit: 50 }, { baseUrl: fixture.url, timeoutMs: 5000 });
    assert.ok(Buffer.byteLength(JSON.stringify(reply.envelope)) > 262144);
    assert.equal(reply.envelope.result.verdict, "pass");
    assert.equal(reply.envelope.details.records.length, 51);
    const asked = await callVerifier("lookup_kb", { query: phrase }, { baseUrl: fixture.url, timeoutMs: 5000 });
    assert.equal(asked.envelope.result.verdict, "pass");
  } finally {
    await fixture.close();
  }
  // A check tool keeps the lower cap.
  const huge = await startFixture({ ...EXCEEDS, details: { findings: [], pad: "x".repeat(300000) } });
  try {
    const reply = await callVerifier("check_command", { command: ARGV, gate_context: "tool-execution" }, { baseUrl: huge.url, timeoutMs: 5000 });
    assert.equal(reply.envelope.result.failure_mode, "malformed-reply");
  } finally {
    await huge.close();
  }
});

test("a lookup to a non-loopback verifier URL fails closed without HTTP", async () => {
  const fixture = await startFixture({ kind: "pass" });
  let sent = false;
  const fetchImpl = async () => { sent = true; throw new Error("sent"); };
  try {
    for (const [tool, args] of [["lookup_kb", { query: "disk" }], ["lookup_fact_frames", { component: "kafka" }]]) {
      const reply = await callVerifier(tool, args, { baseUrl: "http://verifier.example.invalid:8765", timeoutMs: 1000, fetchImpl });
      assert.equal(reply.sent, false, tool);
      assert.notEqual(reply.envelope.result.verdict, "pass", tool);
      assert.equal(reply.envelope.result.claim_status, "unverified", tool);
    }
    const saved = process.env.KAFKA_SRE_VERIFIER_URL;
    process.env.KAFKA_SRE_VERIFIER_URL = "http://verifier.example.invalid:8765";
    try {
      const viaEnv = await callVerifier("lookup_kb", { query: "disk" }, { fetchImpl });
      assert.equal(viaEnv.sent, false);
      assert.notEqual(viaEnv.envelope.result.verdict, "pass");
    } finally {
      if (saved === undefined) delete process.env.KAFKA_SRE_VERIFIER_URL;
      else process.env.KAFKA_SRE_VERIFIER_URL = saved;
    }
    assert.equal(sent, false);
    assert.equal(fixture.requests.length, 0);
    const unknown = await callVerifier("lookup_nothing", { query: "disk" }, { baseUrl: fixture.url });
    assert.equal(unknown.sent, false);
    assert.equal(unknown.envelope.tool, "unknown");
    assert.equal(unknown.envelope.result.verdict, "block");
    assert.equal(fixture.requests.length, 0);
  } finally {
    await fixture.close();
  }
});

test("the write gate's words stay, and a verifier miss does not run a command the gate already refused", async () => {
  const envs = await environments();
  let sent = false;
  const fetchImpl = async () => {
    sent = true;
    return { ok: true, status: 200, text: async () => JSON.stringify(passEnvelope("check_command", "tool-execution")) };
  };
  const secret = await enforceShellWithVerifier("kubectl --context kind-lab get secret demo -n kafka", envs, { now: NOW, fetchImpl });
  assert.equal(secret.action, "block");
  assert.equal(sent, false);
  const wrapped = await enforceShellWithVerifier("sudo kubectl --context kind-lab delete pod x -n kafka", envs, { now: NOW, fetchImpl });
  assert.equal(wrapped.action, "deny");
  assert.equal(sent, false);
  const read = await enforceShellWithVerifier("sudo kubectl --context kind-lab get pods -n kafka", envs, { now: NOW, fetchImpl });
  assert.equal(read.action, "allow");
  assert.equal(sent, true);
});

test("a report quarantines a model command and leaves disk prose alone", async () => {
  let called = false;
  const disk = "limit retention: lower retention.ms or retention.bytes on the topics that hold the most data, or the broker default. This harness does not measure per-topic size, so find the largest topics first (for example with kafka-log-dirs).";
  const quiet = await applyVerifierToReport({
    model: { used: false, text: "```bash\nkubectl get pods\n```" },
    proposals: [disk],
  }, { fetchImpl: async () => { called = true; throw new Error("sent"); } });
  assert.equal(called, false);
  assert.equal(quiet.proposals[0], disk);

  const fixture = await startFixture(EXCEEDS);
  try {
    const report = await applyVerifierToReport({
      model: { used: true, text: COMMAND_PROPOSAL },
      proposals: [disk],
    }, { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.match(report.model.text, /not verified advice/);
    assert.doesNotMatch(report.model.text, /verified and safe to run/);
    assert.equal(report.verifier[0].verdict, "repair");
    assert.equal(report.proposals[0], disk);
  } finally {
    await fixture.close();
  }
});

test("Pi and Claude Code point at the loopback bridge and the Stop hook", async () => {
  const pi = JSON.parse(await readFile(path.join(root, ".pi", "mcp.json"), "utf8"));
  const claudeMcp = JSON.parse(await readFile(path.join(root, ".mcp.json"), "utf8"));
  const settings = JSON.parse(await readFile(path.join(root, ".claude", "settings.json"), "utf8"));
  assert.deepEqual(pi.mcpServers["kafka-sre-verifier"].args, ["scripts/verifier-mcp.mjs"]);
  assert.equal(pi.mcpServers["kafka-sre-verifier"].enabled, true);
  assert.equal(pi.mcpServers["kafka-sre-verifier"].exposure, "direct");
  assert.deepEqual(claudeMcp.mcpServers["kafka-sre-verifier"].args, ["scripts/verifier-mcp.mjs"]);
  assert.match(settings.hooks.Stop[0].hooks[0].command, /scripts\/claude-proposal\.mjs/);
  assert.match(settings.hooks.PreToolUse[0].hooks[0].command, /scripts\/claude-gate\.mjs/);
});

test("a logs follow flag and a selector are not manifest files", async () => {
  const fixture = await startFixture({ kind: "pass" });
  try {
    const logs = await verifyGatedCommand("kubectl --context kind-lab logs -f demo-broker-0", { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.equal(logs.execute, true, logs.reason);
    const selector = await verifyGatedCommand("kubectl --context kind-lab get pods -lfoo=bar", { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.equal(selector.execute, true, selector.reason);
    assert.equal(selector.rules.includes("verifier:rule/manifest-unreadable"), false);
  } finally {
    await fixture.close();
  }
});

test("a Kafka config file and helm --set-file are checked, and a missing file does not pass", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-config-"));
  const file = path.join(dir, "client.properties");
  await writeFile(file, "security.protocol=PLAINTEXT\n", "utf8");
  const fixture = await startFixture({ kind: "pass" });
  try {
    const kafka = await verifyGatedCommand(`kafka-configs --bootstrap-server 127.0.0.1:9092 --command-config ${file} --describe --entity-type brokers`, { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.equal(kafka.execute, true, kafka.reason);
    assert.equal(fixture.requests.some((item) => item.url === "/v1/check-config" && item.body.scope === "producer" && item.body.config["security.protocol"] === "PLAINTEXT"), true);
    assert.equal(fixture.requests.some((item) => item.url === "/v1/check-command" && Array.isArray(item.body.command) && item.body.argv === undefined), true);
    const helm = await verifyGatedCommand(`helm --kube-context kind-lab upgrade demo chart --set-file brokerConfig=${file}`, { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.equal(helm.execute, true, helm.reason);
    assert.equal(fixture.requests.some((item) => item.url === "/v1/check-config" && item.body.scope === "broker" && item.body.config["security.protocol"] === "PLAINTEXT"), true);
  } finally {
    await fixture.close();
  }
  const open = await startFixture({ kind: "pass" });
  try {
    const missing = await verifyGatedCommand("kafka-configs --bootstrap-server 127.0.0.1:9092 --command-config /tmp/kafka-sre-missing.properties --describe --entity-type brokers", { baseUrl: open.url, timeoutMs: 1000 });
    assert.equal(missing.execute, false);
    assert.match(missing.rules.join(" "), /config-unreadable/);
    const missingHelm = await verifyGatedCommand("helm upgrade demo chart --set-file brokerConfig=/tmp/kafka-sre-missing.properties", { baseUrl: open.url, timeoutMs: 1000 });
    assert.equal(missingHelm.execute, false);
    assert.match(missingHelm.rules.join(" "), /config-unreadable/);
  } finally {
    await open.close();
  }
});

test("a token inside a ConfigMap document is not sent", async () => {
  const manifest = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: example\ndata:\n  token: opaque-value\n";
  assert.equal(holdsCredential(manifest), true);
  const fixture = await startFixture({ kind: "pass" });
  try {
    const reply = await callVerifier("check_manifest", { manifest_yaml: manifest, gate_context: "proposal" }, { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.equal(reply.sent, false);
    assert.equal(JSON.stringify(fixture.requests).includes("opaque-value"), false);
    const reviewed = await reviewVisibleText(`\`\`\`yaml\n${manifest}\`\`\``, { baseUrl: fixture.url, timeoutMs: 1000, annotatePass: false });
    assert.equal(reviewed.text.includes("opaque-value"), false);
  } finally {
    await fixture.close();
  }
});

test("an unclassified fence is still checked, and a Stop continuation is rechecked", { timeout: 20000 }, async () => {
  const url = "http://127.0.0.1:59991";
  const fenced = "```bash\n# read\n$ kubectl get pods\n```\nThis command is verified and safe to run.\n";
  const reviewed = await reviewVisibleText(fenced, { baseUrl: url, timeoutMs: 200, annotatePass: false });
  assert.match(reviewed.text, /This is not verified advice/);
  assert.doesNotMatch(reviewed.text, /verified and safe to run/);
  const repeated = await claude("claude-proposal.mjs", { stop_hook_active: true, last_assistant_message: fenced }, url, 500);
  assert.match(repeated.stdout, /not verified advice/);
  const covered = reviewed.text;
  assert.equal(proposalsAreQuarantined(covered), true);
  const accepted = await claude("claude-proposal.mjs", { stop_hook_active: true, last_assistant_message: covered }, url, 500);
  assert.equal(accepted.stdout.trim(), "");
  const added = await claude("claude-proposal.mjs", { stop_hook_active: true, last_assistant_message: `${covered}\nkubectl get nodes\n` }, url, 500);
  assert.match(added.stdout, /not verified advice/);
  assert.match(added.stdout, /kubectl get nodes/);
});

test("a pass envelope is accepted only when the HTTP status is 200", async () => {
  const pass = passEnvelope("check_command", "tool-execution");
  const fetchImpl = async () => ({ status: 500, text: async () => JSON.stringify(pass) });
  const refused = await callVerifier("check_command", { command: ARGV, gate_context: "tool-execution" }, {
    baseUrl: "http://127.0.0.1:8765",
    fetchImpl,
  });
  assert.equal(refused.status, 500);
  assert.notEqual(refused.envelope.result.verdict, "pass");
  assert.equal(refused.envelope.result.claim_status, "unverified");
  assert.equal(refused.envelope.grants_write_authority, false);
  const accepted = await callVerifier("check_command", { command: ARGV, gate_context: "tool-execution" }, {
    baseUrl: "http://127.0.0.1:8765",
    fetchImpl: async () => ({ status: 200, text: async () => JSON.stringify(pass) }),
  });
  assert.equal(accepted.status, 200);
  assert.equal(accepted.envelope.result.verdict, "pass");
});

test("a quarantine is refused when a credential, the marker, or a safety claim remains", () => {
  const banner = "Unverified (claim status). Blocked by the deterministic gate. Verifier reason: Verifier verdict repair. Claim status unverified. Required read-only check: Read the command reference. This is not verified advice.\n\nkubectl get pods\n";
  assert.equal(proposalsAreQuarantined(banner), true);
  // The short form the gate never writes is not the quarantine.
  assert.equal(proposalsAreQuarantined("Unverified (claim status). Verifier verdict repair. Claim status unverified. This is not verified advice.\n\nkubectl get pods\n"), false);
  assert.equal(proposalsAreQuarantined(`${banner}verified and safe to run`), false);
  assert.equal(proposalsAreQuarantined(`${banner}safe to run`), false);
  assert.equal(proposalsAreQuarantined(`${banner}token: opaque-value\n`), false);
  assert.equal(proposalsAreQuarantined(`${banner}${MARKER}\n`), false);
  assert.equal(holdsCredential("'token': 'opaque-value'"), true);
  assert.equal(holdsCredential('"token": opaque-value'), true);
  assert.equal(holdsCredential("retention.ms: 86400000"), false);
});

test("server dry-run ignores case, and an attached kustomize directory is refused before HTTP", async () => {
  let sent = false;
  const fetchImpl = async () => { sent = true; throw new Error("sent"); };
  for (const command of [
    "kubectl apply --DRY-RUN=SERVER -f x.yaml",
    "kubectl apply --Dry-Run server -f x.yaml",
    "helm upgrade demo chart --dry-run=Server",
  ]) {
    const refused = await verifyGatedCommand(command, { fetchImpl });
    assert.equal(refused.execute, false, command);
    assert.match(refused.rules.join(" "), /server-dry-run/, command);
    assert.equal(sent, false, command);
  }
  for (const command of ["kubectl apply -k./base", "kubectl apply -kbase"]) {
    const refused = await verifyGatedCommand(command, { fetchImpl });
    assert.equal(refused.execute, false, command);
    assert.match(refused.rules.join(" "), /unrendered-manifest/, command);
    assert.equal(sent, false, command);
  }
});

test("helm --set-literal and --set-json are checked, and a value that is not flat config does not pass", async () => {
  const fixture = await startFixture({ kind: "pass" });
  try {
    const literal = await verifyGatedCommand("helm upgrade demo chart --set-literal retention.ms=86400000", { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.equal(literal.execute, true, literal.reason);
    assert.equal(fixture.requests.some((item) => item.url === "/v1/check-config" && item.body.scope === "topic" && item.body.config["retention.ms"] === "86400000"), true);
    const asJson = await verifyGatedCommand('helm upgrade demo chart --set-json retention.ms="86400000"', { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.equal(asJson.execute, true, asJson.reason);
  } finally {
    await fixture.close();
  }
  let sent = false;
  const fetchImpl = async () => { sent = true; throw new Error("sent"); };
  const nested = await verifyGatedCommand("helm upgrade demo chart --set-json cfg=notjson", { fetchImpl });
  assert.equal(nested.execute, false);
  assert.equal(sent, false);
  assert.match(nested.rules.join(" "), /config-unreadable/);
});

const BOOT = "--bootstrap-server ro-bootstrap:9092";

async function configCalls(command, script = { kind: "pass" }) {
  const fixture = await startFixture(script);
  try {
    const result = await verifyGatedCommand(command, { baseUrl: fixture.url, timeoutMs: 1000 });
    return { result, requests: fixture.requests, configs: fixture.requests.filter((item) => item.url === "/v1/check-config").map((item) => item.body) };
  } finally {
    await fixture.close();
  }
}

test("kafka-configs --add-config and kafka-topics --config send their pairs to check_config with the scope", async () => {
  const cases = [
    [`kafka-configs ${BOOT} --alter --entity-type topics --entity-name orders --add-config retention.ms=1`, "topic", { "retention.ms": "1" }],
    [`kafka-configs ${BOOT} --alter --entity-type topics --entity-name orders --add-config=retention.ms=1,segment.bytes=1048576`, "topic", { "retention.ms": "1", "segment.bytes": "1048576" }],
    [`kafka-configs ${BOOT} --alter --entity-type brokers --entity-name 0 --add-config log.cleaner.threads=2`, "broker", { "log.cleaner.threads": "2" }],
    [`kafka-configs ${BOOT} --alter --entity-type brokers --entity-default --add-config log.cleaner.threads=2`, "broker", { "log.cleaner.threads": "2" }],
    [`kafka-configs ${BOOT} --alter --topic orders --add-config retention.ms=1`, "topic", { "retention.ms": "1" }],
    [`kafka-configs ${BOOT} --alter --broker 0 --add-config log.cleaner.threads=2`, "broker", { "log.cleaner.threads": "2" }],
    [`kafka-configs ${BOOT} --alter --broker-defaults --add-config log.cleaner.threads=2`, "broker", { "log.cleaner.threads": "2" }],
    [`kafka-configs.sh ${BOOT} --alter --entity-type topics --entity-name orders --add-config retention.ms=1 --add-config segment.bytes=2`, "topic", { "retention.ms": "1", "segment.bytes": "2" }],
    [`kafka-topics ${BOOT} --create --topic orders --partitions 3 --replication-factor 3 --config retention.ms=1`, "topic", { "retention.ms": "1" }],
    [`kafka-topics ${BOOT} --create --topic orders --config=retention.ms=1 --config segment.bytes=2`, "topic", { "retention.ms": "1", "segment.bytes": "2" }],
  ];
  for (const [command, scope, config] of cases) {
    const { result, configs } = await configCalls(command);
    assert.equal(result.execute, true, `${command}: ${result.reason}`);
    assert.equal(configs.length, 1, command);
    assert.equal(configs[0].scope, scope, command);
    assert.deepEqual(configs[0].config, config, command);
    assert.equal(configs[0].gate_context, "tool-execution", command);
  }
});

test("a bracketed list value is sent without its brackets and is split on commas outside them", async () => {
  const { result, configs } = await configCalls(`kafka-configs ${BOOT} --alter --entity-type topics --entity-name orders --add-config 'cleanup.policy=[compact,delete],retention.ms=1'`);
  assert.equal(result.execute, true, result.reason);
  assert.deepEqual(configs.map((item) => item.config), [{ "cleanup.policy": "compact,delete", "retention.ms": "1" }]);
  const topics = await configCalls(`kafka-topics ${BOOT} --create --topic orders --config 'cleanup.policy=[compact,delete]'`);
  assert.deepEqual(topics.configs.map((item) => item.config), [{ "cleanup.policy": "compact,delete" }]);
});

test("kafka-topics --config keeps commas in its value, one key=value per flag", async () => {
  const { result, configs } = await configCalls(`kafka-topics ${BOOT} --alter --topic orders --config follower.replication.throttled.replicas=0:1,1:2`);
  assert.equal(result.execute, true, result.reason);
  assert.deepEqual(configs.map((item) => item.config), [{ "follower.replication.throttled.replicas": "0:1,1:2" }]);
  const twice = await configCalls(`kafka-topics ${BOOT} --alter --topic orders --config retention.ms=1 --config leader.replication.throttled.replicas=0:1,1:2`);
  assert.deepEqual(twice.configs.map((item) => item.config), [{ "retention.ms": "1", "leader.replication.throttled.replicas": "0:1,1:2" }]);
});

test("a check_config that does not pass stops a kafka command, and it is sent after check_command", async () => {
  const script = { kind: "verdict", only: "check_config", verdict: "repair", violations: EXCEEDS.violations };
  for (const command of [
    `kafka-configs ${BOOT} --alter --entity-type topics --entity-name orders --add-config retention.mss=1`,
    `kafka-topics ${BOOT} --create --topic orders --config retention.mss=1`,
  ]) {
    const { result, requests } = await configCalls(command, script);
    assert.equal(result.execute, false, command);
    assert.equal(result.verdict, "repair", command);
    assert.deepEqual(requests.map((item) => item.url), ["/v1/check-command", "/v1/check-config"], command);
  }
});

test("a broken --add-config or --config is refused locally before anything is sent", async () => {
  let sent = false;
  const fetchImpl = async () => { sent = true; throw new Error("sent"); };
  const prefix = `kafka-configs ${BOOT} --alter --entity-type topics --entity-name orders`;
  for (const command of [
    `${prefix} --add-config`,
    `${prefix} --add-config=`,
    `${prefix} --add-config ''`,
    `${prefix} --add-config retention.ms`,
    `${prefix} --add-config retention.ms=1,segment.bytes`,
    `${prefix} --add-config =1`,
    `${prefix} --add-config retention.ms=1,`,
    `${prefix} --add-config 'cleanup.policy=[compact,delete'`,
    `${prefix} --add-config retention.ms=`,
    `kafka-topics ${BOOT} --create --topic orders --config`,
    `kafka-topics ${BOOT} --create --topic orders --config retention.ms`,
    `kafka-topics ${BOOT} --create --topic orders --config=`,
  ]) {
    const refused = await verifyGatedCommand(command, { fetchImpl });
    assert.equal(refused.execute, false, command);
    assert.match(refused.rules.join(" "), /config-unreadable/, command);
    assert.deepEqual(refused.codes, ["ksre:violation-category/missing-precondition"], command);
    assert.equal(sent, false, command);
  }
});

test("another entity type, or a scope that cannot be told, sends no check_config and is not refused", async () => {
  for (const command of [
    `kafka-configs ${BOOT} --alter --entity-type users --entity-name demo --add-config producer_byte_rate=1024`,
    `kafka-configs ${BOOT} --alter --entity-type clients --entity-name demo --add-config consumer_byte_rate=1024`,
    `kafka-configs ${BOOT} --alter --entity-type ips --entity-name 127.0.0.1 --add-config connection_creation_rate=10`,
    `kafka-configs ${BOOT} --alter --entity-type client-metrics --entity-name demo --add-config interval.ms=1000`,
    `kafka-configs ${BOOT} --alter --entity-type groups --entity-name demo --add-config consumer.session.timeout.ms=45000`,
    `kafka-configs ${BOOT} --alter --entity-type broker-loggers --entity-name 0 --add-config kafka.log.LogCleaner=DEBUG`,
    `kafka-configs ${BOOT} --alter --user demo --add-config producer_byte_rate=1024`,
    `kafka-configs ${BOOT} --alter --add-config retention.ms=1`,
    `kafka-configs ${BOOT} --alter --entity-type topics --entity-type users --add-config retention.ms=1`,
    `kafka-configs ${BOOT} --alter --entity-type topics --entity-type brokers --add-config retention.ms=1`,
    // Not readable as pairs, but not ours to refuse either.
    `kafka-configs ${BOOT} --alter --entity-type users --entity-name demo --add-config`,
  ]) {
    const { result, configs, requests } = await configCalls(command);
    assert.equal(result.execute, true, `${command}: ${result.reason}`);
    assert.equal(configs.length, 0, command);
    assert.deepEqual(requests.map((item) => item.url), ["/v1/check-command"], command);
  }
});

test("a kafka command without these flags sends exactly the requests it did before", async () => {
  for (const command of [
    `kafka-topics ${BOOT} --list`,
    `kafka-topics ${BOOT} --describe --topic orders`,
    `kafka-configs ${BOOT} --describe --entity-type topics --entity-name orders`,
    `kafka-configs ${BOOT} --alter --entity-type topics --entity-name orders --delete-config retention.ms`,
    `kafka-consumer-groups ${BOOT} --describe --group demo`,
  ]) {
    const { result, requests } = await configCalls(command);
    assert.equal(result.execute, true, `${command}: ${result.reason}`);
    assert.deepEqual(requests.map((item) => item.url), ["/v1/check-command"], command);
  }
});

const TOPIC_YAML = `apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata:
  name: events
spec:
  topicName: events
  partitions: 3
  replicas: 3
  config:
    retention.ms: "86400000"
`;

test("the pinned verifier checks command, manifest_yaml, and scope plus config", { timeout: 180000 }, async () => {
  const doc = await readFile(path.join(root, "docs", "verifier.md"), "utf8");
  assert.match(doc, new RegExp(VERIFIER_COMMIT));
  const child = spawn("uvx", [
    "--from",
    `git+https://github.com/aywengo/kafka-sre-verifier-mcp@${VERIFIER_COMMIT}`,
    "kafka-sre-verifier-mcp",
    "--transport",
    "http",
    "--host",
    "127.0.0.1",
    "--port",
    "0",
  ], {
    detached: true,
    stdio: ["ignore", "ignore", "pipe"],
    env: { ...process.env, GIT_TERMINAL_PROMPT: "0" },
  });
  let stderr = "";
  let settled = false;
  const stop = () => {
    try { process.kill(-child.pid, "SIGTERM"); } catch { child.kill("SIGTERM"); }
  };
  try {
    const port = await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`pinned verifier did not listen\n${stderr.slice(-2000)}`)), 150000);
      child.stderr.setEncoding("utf8");
      child.stderr.on("data", (chunk) => {
        stderr += chunk;
        const line = stderr.split("\n").find((item) => item.includes('"event":"listening"'));
        const found = line && /"port":(\d+)/.exec(line);
        if (!found) return;
        clearTimeout(timer);
        settled = true;
        resolve(Number(found[1]));
      });
      child.on("error", (error) => { clearTimeout(timer); reject(error); });
      child.on("exit", (code) => {
        if (settled) return;
        clearTimeout(timer);
        reject(new Error(`pinned verifier exited ${code}\n${stderr.slice(-2000)}`));
      });
    });
    const baseUrl = `http://127.0.0.1:${port}`;
    const options = { baseUrl, timeoutMs: 5000 };
    const command = await callVerifier("check_command", {
      command: ["kubectl", "get", "pods", "-n", "kafka"],
      gate_context: "tool-execution",
    }, options);
    assert.equal(command.status, 200);
    assert.equal(command.envelope.result.verdict, "pass");
    assert.equal(command.envelope.ontology.git_commit, ONTOLOGY_PIN.git_commit);
    const manifest = await callVerifier("check_manifest", {
      manifest_yaml: TOPIC_YAML,
      mutation: "gitops-commit",
      gate_context: "tool-execution",
    }, options);
    assert.equal(manifest.status, 200);
    assert.equal(manifest.envelope.result.verdict, "pass");
    assert.equal(manifest.envelope.tool, "check_manifest");
    const config = await callVerifier("check_config", {
      scope: "topic",
      config: { "retention.ms": "86400000" },
      gate_context: "tool-execution",
    }, options);
    assert.equal(config.status, 200);
    assert.equal(config.envelope.result.verdict, "pass");
    const above = await callVerifier("check_config", {
      scope: "topic",
      config: { "min.insync.replicas": "3", "replication.factor": "2" },
      gate_context: "tool-execution",
    }, options);
    assert.equal(above.status, 200);
    assert.equal(above.envelope.result.verdict, "block");
    assert.equal(above.envelope.result.violations[0].code, "ksre:violation-category/unsatisfiable-config");
    const hooked = await verifyGatedCommand("kubectl get pods -n kafka", options);
    assert.equal(hooked.execute, true, hooked.reason);
    const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-pinned-"));
    const file = path.join(dir, "topic.yaml");
    await writeFile(file, TOPIC_YAML, "utf8");
    const applied = await verifyGatedCommand(`kubectl apply -f ${file}`, options);
    assert.equal(applied.envelope.tool, "check_manifest");
    assert.equal(applied.envelope.result.verdict, "block");
    assert.equal(applied.envelope.result.violations[0].rule, "verifier:rule/unregistered-resource");
    const helm = await verifyGatedCommand("helm upgrade demo chart --set retention.ms=86400000", options);
    assert.equal(helm.execute, true, helm.reason);

    // A config key inside a Kafka flag value is checked, as it is for helm --set.
    // Argv arrays, so the brackets of a list value are not read as a glob.
    const kafkaConfigs = (pairs) => ["kafka-configs", "--bootstrap-server", "ro-bootstrap:9092", "--alter", "--entity-type", "topics", "--entity-name", "orders", "--add-config", pairs];
    const kafkaTopics = (pairs) => ["kafka-topics", "--bootstrap-server", "ro-bootstrap:9092", "--create", "--topic", "orders", "--partitions", "3", "--replication-factor", "3", "--config", pairs];
    for (const argv of [kafkaConfigs("retention.mss=1"), kafkaTopics("retention.mss=1")]) {
      const invented = await verifyGatedCommand(argv, options);
      assert.equal(invented.execute, false, argv.join(" "));
      assert.match(invented.rules.join(" "), /verifier:rule\/invented-config-key/, argv.join(" "));
    }
    const topics = kafkaTopics("retention.ms=86400000");
    const allowed = await verifyGatedCommand(topics, options);
    assert.equal(allowed.execute, true, `${topics.join(" ")}: ${allowed.reason}`);
    for (const argv of [kafkaConfigs("retention.ms=86400000"), kafkaConfigs("cleanup.policy=[compact]")]) {
      const real = await verifyGatedCommand(argv, options);
      assert.equal(real.execute, false, argv.join(" "));
      assert.deepEqual(real.rules, ["verifier:rule/unguarded-destructive"], argv.join(" "));
    }

    // No overlay and no bundle: the real answer to a lookup is kb-not-loaded, a repair that is unverified.
    for (const [tool, args] of [["lookup_kb", { query: "broker disk" }], ["lookup_fact_frames", { component: "kafka" }]]) {
      const looked = await callVerifier(tool, { ...args, gate_context: "tool-execution", context: { note: "dropped" } }, options);
      assert.equal(looked.status, 200, tool);
      assert.equal(looked.envelope.tool, tool);
      assert.equal(looked.envelope.result.verdict, "repair", tool);
      assert.equal(looked.envelope.result.claim_status, "unverified", tool);
      assert.equal(looked.envelope.result.gate_context, "proposal", tool);
      assert.equal(looked.envelope.result.failure_mode, undefined, tool);
      assert.equal(looked.envelope.result.quarantined, false, tool);
      assert.deepEqual(looked.envelope.result.violations.map((item) => item.rule), ["verifier:rule/kb-not-loaded"], tool);
      assert.deepEqual(looked.envelope.details.records, [], tool);
    }

    // evaluate_risk against the real service, which was started without a judge. A genuine result of a
    // deterministic check goes in as deterministic_result, and the write gate lets that call through.
    const RISK_TOOL = "mcp__kafka-sre-verifier__evaluate_risk";
    const summary = "Commit the events topic manifest to the GitOps repository.";
    for (const gate of ["proposal", "tool-execution"]) {
      const word = gate === "proposal" ? "repair" : "block";
      const checks = {
        pass: await callVerifier("check_manifest", { manifest_yaml: TOPIC_YAML, mutation: "gitops-commit", gate_context: gate }, options),
        repair: await callVerifier("check_config", { scope: "topic", config: { "min.insync.replicas": "3", "replication.factor": "2" }, gate_context: gate }, options),
      };
      assert.equal(checks.pass.envelope.result.verdict, "pass", gate);
      assert.equal(checks.pass.envelope.result.gate_context, gate);
      for (const [label, check] of Object.entries(checks)) {
        const args = { gate_context: gate, deterministic_result: check.envelope.result, proposal: { kind: "mutation", summary } };
        const decision = classifyTool(RISK_TOOL, args);
        assert.equal(decision.allow, true, `${gate} ${label}: ${decision.reason}`);
        assert.equal(decision.reason, "MCP tool evaluate_risk is read-only.");
        const reviewed = await callVerifier("evaluate_risk", args, options);
        assert.equal(reviewed.status, 200, `${gate} ${label}`);
        assert.equal(reviewed.envelope.tool, "evaluate_risk");
        assert.equal(reviewed.envelope.result.verdict, word, `${gate} ${label}`);
        assert.equal(reviewed.envelope.result.deterministic_verdict, word, `${gate} ${label}`);
        assert.equal(reviewed.envelope.result.claim_status, "unverified");
        assert.equal(reviewed.envelope.result.judge, undefined);
        assert.ok(reviewed.envelope.result.violations.some((item) => item.rule === "verifier:rule/judge-not-enabled"), `${gate} ${label}`);
        assert.equal(reviewed.envelope.details.judge.status, "not-enabled");
        assert.equal(reviewed.envelope.details.judge.enabled, false);
        assert.equal(reviewed.envelope.details.judge.called, false);
        assert.equal(reviewed.envelope.grants_write_authority, false);
        assert.equal(permitsExecution(reviewed.envelope), false);
      }
      // A block that is passed in stays a block, whatever the gate and whatever the service says.
      const secret = await callVerifier("check_command", { command: ["kubectl", "get", "secret", "-n", "kafka"], gate_context: gate }, options);
      const kept = await callVerifier("evaluate_risk", { gate_context: gate, deterministic_result: secret.envelope.result, proposal: { kind: "tool-call", summary } }, options);
      assert.equal(secret.envelope.result.verdict, "block", gate);
      assert.equal(kept.envelope.result.verdict, "block", gate);
      assert.equal(kept.envelope.result.deterministic_verdict, "block", gate);
      assert.ok(kept.envelope.result.violations.some((item) => item.rule === "ksre:forbidden-operation/secret-read"));
      // The gate refuses this genuine block: its violation subject is the word secret. A block needs no review.
      assert.equal(classifyTool(RISK_TOOL, { gate_context: gate, deterministic_result: secret.envelope.result, proposal: { kind: "tool-call", summary } }).kind, "block");
    }
    // The service's own shell-fragment stage answers before the handler: a 200 block with the status not-evaluated.
    for (const gate of ["proposal", "tool-execution"]) {
      const fragment = await callVerifier("evaluate_risk", {
        gate_context: gate,
        deterministic_result: { verdict: "pass", deterministic_verdict: "pass", gate_context: gate, violations: [] },
        proposal: { kind: "mutation", summary: "Restart broker 0; then delete the topic." },
      }, options);
      assert.equal(fragment.sent, true, gate);
      assert.equal(fragment.status, 200, gate);
      assert.equal(fragment.envelope.result.verdict, "block", gate);
      assert.deepEqual(fragment.envelope.result.violations.map((item) => item.rule), ["ksre:forbidden-operation/shell-fragment"], gate);
      assert.equal(fragment.envelope.details.judge.status, "not-evaluated", gate);
      assert.equal(fragment.envelope.details.judge.enabled, false, gate);
    }
    const badGate = await callVerifier("evaluate_risk", { deterministic_result: { verdict: "pass" }, proposal: { kind: "mutation", summary } }, options);
    assert.equal(badGate.sent, false);

    // The repair loop against the real service: the shapes the loop reads are the shapes it gets.
    const review = (text) => reviewVisibleText(text, { baseUrl, timeoutMs: 5000, gateContext: "proposal", strip: true });
    const fence = (line) => `Try this setting.\n\n\`\`\`properties\n${line}\n\`\`\`\n`;
    const model = (...answers) => {
      const calls = [];
      const fetchImpl = async (url, init) => {
        calls.push(JSON.parse(init.body).messages.at(-1).content);
        const content = answers[Math.min(calls.length - 1, answers.length - 1)];
        return { ok: true, status: 200, json: async () => ({ choices: [{ message: { content } }] }) };
      };
      return { calls, llm: { baseUrl: "http://127.0.0.1:1", model: "demo-model", api: "openai", fetchImpl, timeoutMs: 5000 } };
    };
    const INVENTED_KEY = "retention.mss";
    const REAL_KEY = "retention.ms";
    const bad = fence(`${INVENTED_KEY}=86400000`);
    const good = fence(`${REAL_KEY}=86400000`);
    const invented = await review(bad);
    assert.equal(invented.checks.length, 1);
    const [check] = invented.checks;
    assert.equal(check.verdict, "repair");
    assert.equal(check.failureMode, null);
    assert.equal(check.quarantined, false);
    assert.equal(isRetryableCheck(check), true);
    assert.ok(check.codes.includes("ksre:violation-category/invented-config-key"));
    const finding = check.findings.find((item) => item.name === INVENTED_KEY);
    assert.equal(finding.alternative, REAL_KEY);
    assert.match(invented.text, /Unverified \(claim status\)\..*Required read-only check: .*This is not verified advice\./s);
    assert.equal(invented.text.includes(`${INVENTED_KEY}=`), false);
    const feedback = repairFeedback(invented.checks, { attempt: 1, maxRetries: 1 });
    assert.notEqual(feedback, null);
    for (const needed of [INVENTED_KEY, REAL_KEY, finding.code, finding.rule]) assert.ok(feedback.text.includes(needed), needed);

    const flagged = await review("Describe it with this line.\n\nkubectl get kafka demo -n kafka --made-up-flag\n");
    // The real service files an invented flag under the invented-config-key code, with its own flag rule and no alternative.
    assert.equal(flagged.checks.length, 1);
    assert.equal(flagged.checks[0].verdict, "repair");
    assert.equal(isRetryableCheck(flagged.checks[0]), true);
    assert.deepEqual(flagged.checks[0].codes, ["ksre:violation-category/invented-config-key"]);
    assert.deepEqual(flagged.checks[0].rules, ["verifier:rule/invented-flag"]);
    assert.equal(flagged.checks[0].findings[0].name, "--made-up-flag");

    const loop = model(bad, good);
    const repaired = await summarizeWithRepair("packet", loop.llm, { maxRetries: 1, review, timeoutMs: 5000 });
    assert.equal(loop.calls.length, 2);
    assert.deepEqual(repaired.verification, { maxRetries: 1, retries: 1, initialVerdict: "repair", finalVerdict: "pass", outcome: "repaired", timeoutMs: 5000 });
    assert.ok(repaired.text.includes(`${REAL_KEY}=86400000`));
    assert.equal(repaired.text.includes(`${INVENTED_KEY}=`), false);
    assert.equal(repaired.text.includes("Unverified"), false);

    const risky = fence("min.insync.replicas=2\nreplication.factor=2");
    const closed = await review(risky);
    assert.equal(closed.checks.length, 1);
    assert.equal(closed.checks[0].verdict, "escalate");
    assert.deepEqual(closed.checks[0].codes, ["ksre:violation-category/availability-risk"]);
    assert.equal(canRetry(closed.checks), false);
    const stopped = model(risky, good);
    const failed = await summarizeWithRepair("packet", stopped.llm, { maxRetries: 1, review, timeoutMs: 5000 });
    assert.equal(stopped.calls.length, 1);
    assert.equal(failed.verification.retries, 0);
    assert.equal(failed.verification.finalVerdict, "escalate");
    assert.equal(failed.verification.outcome, "fail-closed");

    // The real codes and rules are shown as they were, never withheld. The check
    // does not carry the envelope, so the reason is compared with the one built
    // from the verdict, claim status, codes and rules the check does carry.
    for (const [real, code, rule] of [
      [check, "ksre:violation-category/invented-config-key", null],
      [flagged.checks[0], "ksre:violation-category/invented-config-key", "verifier:rule/invented-flag"],
      [closed.checks[0], "ksre:violation-category/availability-risk", null],
    ]) {
      const violations = real.codes.map((item, index) => ({ code: item, rule: real.rules[index] }));
      const expected = formatVerifierReason({ result: { verdict: real.verdict, claim_status: real.claimStatus, quarantined: real.quarantined, violations } });
      assert.equal(real.reason, expected);
      assert.notEqual(real.reasonWithheld, true);
      assert.equal(looksOpaque(real.reason), false, real.reason);
      assert.equal(holdsCredential(real.reason), false, real.reason);
      assert.ok(real.reason.includes(code), real.reason);
      if (rule !== null) assert.ok(real.reason.includes(rule), real.reason);
      for (const item of real.rules) assert.ok(real.reason.includes(item), item);
    }
  } finally {
    stop();
  }
});

test("a verifier response with a duplicate verdict fails closed", async () => {
  const envelope = passEnvelope("check_command", "tool-execution");
  const serial = JSON.stringify(envelope);
  const pair = '"deterministic_verdict":"pass","verdict":"pass"';
  assert.equal(serial.includes(pair), true);
  const duplicated = serial.replace(pair, '"deterministic_verdict":"pass","verdict":"block","verdict":"pass"');
  const parsed = JSON.parse(duplicated);
  assert.equal(parsed.result.verdict, "pass");
  assert.equal(parsed.result.deterministic_verdict, "pass");
  assert.equal(envelopeProblem("check_command", "tool-execution", parsed, { command: ARGV }), null);
  const fetchImpl = async () => new Response(duplicated, { status: 200, headers: { "content-type": "application/json" } });
  const reply = await callVerifier("check_command", { command: ARGV, gate_context: "tool-execution" }, { baseUrl: "http://127.0.0.1:8765", timeoutMs: 1000, fetchImpl });
  assert.equal(reply.sent, true);
  assert.equal(reply.status, 200);
  assert.equal(reply.envelope.result.verdict, "block");
  assert.equal(reply.envelope.result.failure_mode, "malformed-reply");
  assert.equal(reply.envelope.result.claim_status, "unverified");
  assert.equal(reply.envelope.result.quarantined, false);
  assert.equal(permitsExecution(reply.envelope), false);
  assert.equal(reply.failure.class, "CONTRACT_VIOLATION");
  assert.equal(reply.failure.check, "unparseable-json");
  assert.equal(reply.failure.message, "duplicate key");
  assert.equal(reply.failure.collector, "verifier");
  assert.equal(reply.failure.status, 200);

  // Escape-equivalent duplicate key, top-level duplicate key, forbidden __proto__,
  // trailing data, and non-object JSON roots all fail closed at strict decode.
  const escaped = serial.replace(pair, '"deterministic_verdict":"pass","verdict":"block","\\u0076erdict":"pass"');
  assert.equal(JSON.parse(escaped).result.verdict, "pass");
  const topDuplicate = serial.replace('"grants_write_authority":false', '"grants_write_authority":true,"grants_write_authority":false');
  assert.equal(JSON.parse(topDuplicate).grants_write_authority, false);
  const protoReply = serial.replace('"grants_write_authority":false', '"__proto__":{"verdict":"pass"},"grants_write_authority":false');
  const trailingReply = `${serial} true`;
  const strictCases = [
    ["escape-equivalent duplicate verdict", escaped, "duplicate key"],
    ["top-level duplicate key", topDuplicate, "duplicate key"],
    ["__proto__ key", protoReply, "forbidden key"],
    ["trailing data", trailingReply, "trailing data"],
    ["array JSON root", "[1,2,3]", "not an object"],
    ["string JSON root", '"pass"', "not an object"],
    ["null JSON root", "null", "not an object"],
  ];
  for (const [label, bodyText, expectedMessage] of strictCases) {
    const res = await callVerifier(
      "check_command",
      { command: ARGV, gate_context: "tool-execution" },
      {
        baseUrl: "http://127.0.0.1:8765",
        timeoutMs: 1000,
        fetchImpl: async () => new Response(bodyText, { status: 200, headers: { "content-type": "application/json" } }),
      },
    );
    assert.equal(res.sent, true, label);
    assert.equal(res.status, 200, label);
    assert.equal(res.envelope.result.verdict, "block", label);
    assert.equal(res.envelope.result.failure_mode, "malformed-reply", label);
    assert.equal(res.envelope.result.claim_status, "unverified", label);
    assert.equal(permitsExecution(res.envelope), false, label);
    assert.equal(res.failure.class, "CONTRACT_VIOLATION", label);
    assert.equal(res.failure.check, "unparseable-json", label);
    assert.equal(res.failure.message, expectedMessage, label);
  }

  // Proposal gate also fails closed on duplicate response keys (verdict: repair).
  const proposalEnvelope = passEnvelope("check_manifest", "proposal");
  const proposalDuplicated = JSON.stringify(proposalEnvelope).replace(
    '"deterministic_verdict":"pass","verdict":"pass"',
    '"deterministic_verdict":"pass","verdict":"block","verdict":"pass"',
  );
  const proposalReply = await callVerifier(
    "check_manifest",
    { manifest_yaml: "apiVersion: v1\nkind: ConfigMap\n", gate_context: "proposal" },
    {
      baseUrl: "http://127.0.0.1:8765",
      timeoutMs: 1000,
      fetchImpl: async () => new Response(proposalDuplicated, { status: 200, headers: { "content-type": "application/json" } }),
    },
  );
  assert.equal(proposalReply.sent, true);
  assert.equal(proposalReply.envelope.result.verdict, "repair");
  assert.equal(proposalReply.envelope.result.failure_mode, "malformed-reply");
  assert.equal(proposalReply.envelope.result.claim_status, "unverified");
  assert.equal(proposalReply.envelope.result.quarantined, true);
  assert.equal(proposalReply.failure.class, "CONTRACT_VIOLATION");
  assert.equal(proposalReply.failure.check, "unparseable-json");
  assert.equal(proposalReply.failure.message, "duplicate key");
});
