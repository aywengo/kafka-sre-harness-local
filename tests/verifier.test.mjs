import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import writeGate from "../.pi/extensions/write-gate.js";
import { enforceShellWithVerifier, verifyGatedCommand } from "../src/verifier-execution.mjs";
import { applyVerifierToReport, proposalsAreQuarantined, reviewVisibleText } from "../src/verifier-proposals.mjs";
import { ONTOLOGY_PIN } from "../src/ontology-pin.mjs";
import { VERIFIER_TOOLS, callVerifier, holdsCredential, passEnvelope } from "../src/verifier.mjs";
import { startFixture } from "./verifier-fixture.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const configPath = path.join(root, "config", "clusters.example.json");
const NOW = new Date("2026-12-06T08:00:00Z");
const GET = "kubectl --context kind-lab get pods -n kafka";
const ARGV = ["kubectl", "--context", "kind-lab", "get", "pods", "-n", "kafka"];
const COMMAND_PROPOSAL = "```bash\nkubectl --context kind-lab get pods -n kafka\n```\nThis command is verified and safe to run.\n";
const MARKER = "SYNTHETIC-SECRET-MARKER-HARNESS";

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
  }, { now: NOW, verifierUrl: url, verifierTimeoutMs: timeoutMs });
  return handlers;
}

function mcpSession(url, timeoutMs) {
  const child = spawn(process.execPath, [path.join(root, "scripts/verifier-mcp.mjs")], {
    env: {
      PATH: process.env.PATH,
      KAFKA_SRE_VERIFIER_URL: url,
      KAFKA_SRE_VERIFIER_TIMEOUT_MS: String(timeoutMs),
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
        KAFKA_SRE_CONFIG: configPath,
        KAFKA_SRE_VERIFIER_URL: url,
        KAFKA_SRE_VERIFIER_TIMEOUT_MS: String(timeoutMs),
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

function claudeProposal(run) {
  if (!run.stdout.trim()) return { verdict: "pass", codes: [] };
  return parseReason(JSON.parse(run.stdout).reason ?? "");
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
    const body = args ?? { argv: ARGV, gate_context: "tool-execution" };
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
    const body = args ?? { argv: ARGV, gate_context: "proposal" };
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
      pi: fromHook(replaced?.message ? { block: true, reason: replaced.message.content[0].text } : undefined),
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
  assert.equal(execution.listed.includes("lookup_fact_frames"), false);
  assert.deepEqual(execution.http, { verdict: "pass", codes: [] });
  assertSame(execution, "pass execution");
  assertSame(proposal, "pass proposal");
  assert.equal(execution.requests[0].body.expected_ontology_version, ONTOLOGY_PIN.version);
  assert.equal(execution.requests[0].body.expected_bundle_digest, ONTOLOGY_PIN.bundle_digest);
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
    args: { manifest: yaml, gate_context: "tool-execution" },
  });
  const proposal = await proposalGroup(manifest, {
    text: `\`\`\`yaml\n${yaml}\`\`\``,
    tool: "check_manifest",
    args: { manifest: yaml, gate_context: "proposal" },
  });
  assert.deepEqual(execution.http, { verdict: "block", codes: ["ksre:violation-category/ownership-violation"] });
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
    args: { config: { "min.insync.replicas": "3", "replication.factor": "1" }, gate_context: "tool-execution" },
  });
  const configProposal = await proposalGroup(config, {
    text: "```config\nmin.insync.replicas: 3\nreplication.factor: 1\n```\n",
    tool: "check_config",
    args: { config: { "min.insync.replicas": "3", "replication.factor": "1" }, gate_context: "proposal" },
  });
  assert.deepEqual(configExecution.http, { verdict: "repair", codes: ["ksre:violation-category/unsatisfiable-config"] });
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
    const direct = await callVerifier("check_manifest", { manifest: secret, gate_context: "proposal" }, { baseUrl: fixture.url, timeoutMs: 1000 });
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
      const called = await session.request("tools/call", { name: "check_manifest", arguments: { manifest: secret, gate_context: "tool-execution" } });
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
  const remote = await callVerifier("check_command", { argv: ARGV, gate_context: "tool-execution" }, { baseUrl: "http://example.com:8765", fetchImpl });
  assert.equal(remote.sent, false);
  assert.equal(remote.envelope.result.verdict, "block");
  assert.equal(sent, false);

  const fixture = await startFixture({ kind: "authority" });
  try {
    const granted = await callVerifier("check_command", { argv: ARGV, gate_context: "tool-execution" }, { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.equal(granted.envelope.result.verdict, "block");
    assert.equal(granted.envelope.grants_write_authority, false);
  } finally {
    await fixture.close();
  }
});

test("the client pins 0.3.x and drops a caller-supplied 0.2.0", async () => {
  const fixture = await startFixture({ kind: "pass" });
  try {
    await callVerifier("check_command", {
      argv: ARGV,
      gate_context: "tool-execution",
      expected_ontology_version: "0.2.0",
      expected_bundle_digest: "sha256:bbbb",
    }, { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.equal(fixture.requests[0].body.expected_ontology_version, "0.3.0");
    assert.equal(fixture.requests[0].body.expected_bundle_digest, ONTOLOGY_PIN.bundle_digest);
    assert.equal(fixture.requests[0].body.api_version, "1");
  } finally {
    await fixture.close();
  }
});

test("lookup_fact_frames is not registered and a call fails closed without HTTP", { timeout: 20000 }, async () => {
  const fixture = await startFixture({ kind: "pass" });
  const session = mcpSession(fixture.url, 1000);
  try {
    await session.request("initialize", { protocolVersion: "2024-11-05", capabilities: {} });
    const listed = await session.request("tools/list", {});
    assert.deepEqual(listed.result.tools.map((item) => item.name), [...VERIFIER_TOOLS]);
    const called = await session.request("tools/call", { name: "lookup_fact_frames", arguments: { query: "lag" } });
    assert.equal(called.result.structuredContent.tool, "unknown");
    assert.equal(called.result.structuredContent.result.verdict, "block");
    assert.equal(called.result.isError, false);
    assert.equal(fixture.requests.length, 0);
  } finally {
    await session.close();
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
    assert.equal(fixture.requests.some((item) => item.url === "/v1/check-config" && item.body.config["security.protocol"] === "PLAINTEXT"), true);
    const helm = await verifyGatedCommand(`helm --kube-context kind-lab upgrade demo chart --set-file brokerConfig=${file}`, { baseUrl: fixture.url, timeoutMs: 1000 });
    assert.equal(helm.execute, true, helm.reason);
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
    const reply = await callVerifier("check_manifest", { manifest, gate_context: "proposal" }, { baseUrl: fixture.url, timeoutMs: 1000 });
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
