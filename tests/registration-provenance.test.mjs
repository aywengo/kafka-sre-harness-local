import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { chmod, mkdir, mkdtemp, readFile, realpath, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { createServer } from "node:http";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { NO_OPTION_EVAL_ENV } from "./option-eval-fixture.mjs";
import writeGate from "../.pi/extensions/write-gate.js";
import { evaluateAskOptions, validateAskOptions } from "../src/ask-options.mjs";
import { executeDiagnosticPlan, validateDiagnosticPlan } from "../src/diagnostic-plan.mjs";
import { listEnvironments } from "../src/environments.mjs";
import { gateToolCall, verifyMcpRegistration } from "../src/gate-hook.mjs";
import { schemaForToolName } from "../src/provider-argument-guard.mjs";
import { passEnvelope } from "../src/verifier.mjs";

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const CLAUDE_HOOK = path.join(REPO_ROOT, "scripts", "claude-gate.mjs");
const NOW = new Date("2026-12-02T00:00:00Z");

function validRiskArgs() {
  return {
    gate_context: "proposal",
    deterministic_result: { verdict: "pass", deterministic_verdict: "pass", gate_context: "proposal" },
    proposal: { kind: "mutation", summary: "Update topic retention." },
  };
}

function makeEnvironments(mcpByEnv = [["kafka-sre-verifier"], ["schema-registry"]]) {
  const verifiedAt = new Date().toISOString().slice(0, 10);
  return {
    environments: mcpByEnv.map((mcp, idx) => ({
      name: idx === 0 ? "lab" : `env-${idx}`,
      trust: idx === 0 ? "allow-all" : "read-only",
      kubeContext: `ctx-${idx}`,
      namespace: "kafka",
      kafka: `cluster-${idx}`,
      mcp,
      ownership: { verifiedAt, gitopsManaged: false },
    })),
  };
}

async function writeClusterConfig(t, content = makeEnvironments()) {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-prov-cfg-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const file = path.join(dir, "clusters.json");
  await writeFile(file, JSON.stringify(content), "utf8");
  return file;
}

async function makeMcpWorkspace(t, { mcpJson, writeBridge = true, rawMcpContent } = {}) {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-prov-ws-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  if (writeBridge) {
    await mkdir(path.join(dir, "scripts"), { recursive: true });
    await writeFile(path.join(dir, "scripts", "verifier-mcp.mjs"), "// synthetic bridge stub\n", "utf8");
  }
  if (rawMcpContent !== undefined) {
    await writeFile(path.join(dir, ".mcp.json"), rawMcpContent);
  } else if (mcpJson !== undefined) {
    await writeFile(path.join(dir, ".mcp.json"), JSON.stringify(mcpJson), "utf8");
  }
  return dir;
}

function canonicalMcp(overrides = {}) {
  return {
    mcpServers: {
      "kafka-sre-verifier": {
        command: "node",
        args: ["scripts/verifier-mcp.mjs"],
        ...overrides,
      },
    },
  };
}

const VALID_VERIFIER_CALLS = [
  ["check_action", { action_id: "ksre:action/topic-config-change" }],
  ["plan_diagnostics", { symptom: "ksre:symptom/urp-spike" }],
  ["check_config", { scope: "topic", config: { "retention.ms": "86400000" } }],
  ["check_manifest", { manifest_yaml: "apiVersion: kafka.strimzi.io/v1beta2\nkind: KafkaTopic\nmetadata:\n  name: orders\n" }],
  ["check_command", { command: "kubectl get pods -n kafka" }],
  ["lookup_fact_frames", { component: "kafka" }],
  ["lookup_kb", { query: "under replicated partitions" }],
  ["evaluate_risk", validRiskArgs()],
];

test("gateToolCall supplies verified .mcp.json provenance for all canonical verifier leaves and still enforces policy", async (t) => {
  const cfgBound = await writeClusterConfig(t, makeEnvironments([["kafka-sre-verifier"], ["schema-registry"]]));
  const cfgAbsent = await writeClusterConfig(t, makeEnvironments([["schema-registry"], ["brokers"]]));
  const cfgAmbiguous = await writeClusterConfig(t, makeEnvironments([["kafka-sre-verifier"], ["kafka-sre-verifier"]]));
  const missingDir = await mkdtemp(path.join(tmpdir(), "kafka-sre-prov-none-"));
  t.after(() => rm(missingDir, { recursive: true, force: true }));
  const cfgMissing = path.join(missingDir, "clusters.json");

  for (const [leaf, input] of VALID_VERIFIER_CALLS) {
    for (const server of ["kafka-sre-verifier", "kafka_sre_verifier"]) {
      const toolName = `mcp__${server}__${leaf}`;
      const allowed = await gateToolCall({ toolName, toolInput: input }, { configFile: cfgBound, now: NOW });
      assert.equal(allowed.action, "allow", `${toolName} should be allowed with bound env`);

      const noEnv = await gateToolCall({ toolName, toolInput: input }, { configFile: cfgMissing, now: NOW });
      assert.equal(noEnv.action, "allow", `${toolName} should be allowed with no environments file`);
    }
  }

  // Binding absence and ambiguity remain strictly denied.
  const absent = await gateToolCall(
    { toolName: "mcp__kafka-sre-verifier__lookup_kb", toolInput: { query: "lag" } },
    { configFile: cfgAbsent, now: NOW },
  );
  assert.equal(absent.action, "deny");
  assert.match(absent.reason, /absent/);

  const ambiguous = await gateToolCall(
    { toolName: "mcp__kafka-sre-verifier__lookup_kb", toolInput: { query: "lag" } },
    { configFile: cfgAmbiguous, now: NOW },
  );
  assert.equal(ambiguous.action, "deny");
  assert.match(ambiguous.reason, /ambiguous/);

  // Impostor servers, unknown leaves, and reserved leaves on other servers stay denied.
  for (const toolName of [
    "mcp__kafka-sre_verifier__lookup_kb",
    "mcp__evil-kafka-sre-verifier__check_command",
    "mcp__kafka-sre-verifier-mcp-evil__lookup_kb",
    "mcp__evil-kafka-sre-verifier-mcp__check_command",
    "mcp__kafka-sre-verifier2__lookup_kb",
    "mcp__kafka-sre-verifier__check_other",
    "mcp__kafka-sre-verifier__list_topics",
    "mcp__kafka-sre-verifier__check-command",
    "mcp__kafka-sre-verifier__check.command",
    "mcp__kafka-sre-verifier__check:command",
    "mcp__kafka-sre-verifier__Check-Command",
    "mcp__kafka-sre-verifier__check_command__extra",
    "mcp__kafka-sre-verifier__Lookup_Kb",
    "mcp__brokers__check_command",
    "mcp__evil-check__command",
    "mcp__evil_check__command",
    "mcp__foo__check-command",
    "mcp__foo__check--command",
    "mcp__foo__lookup-fact-frames",
    "mcp__evil__check_command_v2",
    "mcp__schema-registry__lookup_kb",
  ]) {
    const res = await gateToolCall({ toolName, toolInput: { query: "lag" } }, { configFile: cfgBound, now: NOW });
    assert.equal(res.action, "deny", `${toolName} must be denied`);
    assert.equal(res.decision.action, "deny", `${toolName} must stay policy deny under allow-all`);
  }

  // Malformed or credential-carrying arguments on canonical verifier tools stay blocked.
  for (const [toolName, toolInput] of [
    ["mcp__kafka-sre-verifier__lookup_kb", { query: "lag", password: "SYNTHETIC_PLACEHOLDER" }],
    ["mcp__kafka-sre-verifier__lookup_kb", { query: "lag", limit: 999 }],
    ["mcp__kafka-sre-verifier__lookup_kb", {}],
    ["mcp__kafka-sre-verifier__check_command", { command: "kubectl get pods; rm -rf /" }],
    ["mcp__kafka-sre-verifier__check_manifest", { manifest_yaml: "apiVersion: v1\nkind: Secret\ndata:\n  k: SYNTHETIC\n" }],
    ["mcp__kafka-sre-verifier__evaluate_risk", { gate_context: "proposal" }],
  ]) {
    const res = await gateToolCall({ toolName, toolInput }, { configFile: cfgBound, now: NOW });
    assert.equal(res.action, "deny", `${toolName} bad input must be denied`);
    assert.equal(res.decision.action, "block", `${toolName} bad input must be block`);
  }
});

test("spawned scripts/claude-gate.mjs allows valid verifier calls and blocks bad ones", async (t) => {
  const server = createServer((req, res) => {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify(passEnvelope("check_command", "tool-execution")));
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const verifierUrl = `http://127.0.0.1:${server.address().port}`;
  const auditDir = await mkdtemp(path.join(tmpdir(), "kafka-sre-prov-audit-"));
  t.after(() => rm(auditDir, { recursive: true, force: true }));
  const cfg = await writeClusterConfig(t, makeEnvironments([["kafka-sre-verifier"]]));

  const runHook = (payload) => new Promise((resolve) => {
    const child = spawn(process.execPath, [CLAUDE_HOOK], {
      env: {
        PATH: process.env.PATH,
        ...NO_OPTION_EVAL_ENV,
        KAFKA_SRE_CONFIG: cfg,
        KAFKA_SRE_VERIFIER_URL: verifierUrl,
        KAFKA_SRE_AUDIT: auditDir,
      },
      stdio: ["pipe", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (c) => { stdout += c; });
    child.stderr.on("data", (c) => { stderr += c; });
    child.on("exit", (status) => {
      resolve({ status, stdout, stderr, answer: stdout.trim() ? JSON.parse(stdout).hookSpecificOutput : null });
    });
    child.stdin.end(JSON.stringify(payload));
  });

  for (const [leaf, tool_input] of VALID_VERIFIER_CALLS) {
    const res = await runHook({ tool_name: `mcp__kafka-sre-verifier__${leaf}`, tool_input });
    assert.equal(res.status, 0, leaf);
    assert.equal(res.stdout, "", `claude-gate should allow mcp__kafka-sre-verifier__${leaf}`);
  }

  const impostor = await runHook({ tool_name: "mcp__evil-kafka-sre-verifier__lookup_kb", tool_input: { query: "lag" } });
  assert.equal(impostor.status, 0);
  assert.equal(impostor.answer.permissionDecision, "deny");

  const secretArg = await runHook({
    tool_name: "mcp__kafka-sre-verifier__lookup_kb",
    tool_input: { query: "lag", token: "SYNTHETIC_PLACEHOLDER" },
  });
  assert.equal(secretArg.status, 0);
  assert.equal(secretArg.answer.permissionDecision, "deny");
});

test("verifyMcpRegistration accepts canonical benign options and fails closed on every tampered, symlinked, or spoofed config", async (t) => {
  const cfg = await writeClusterConfig(t, makeEnvironments([["kafka-sre-verifier"]]));
  const lookup = { toolName: "mcp__kafka-sre-verifier__lookup_kb", toolInput: { query: "lag" } };

  // Benign valid configurations accepted:
  {
    const ws = await makeMcpWorkspace(t, {
      mcpJson: {
        $schema: "https://example.invalid/mcp.schema.json",
        mcpServers: {
          "schema-registry": { command: "docker", args: ["run", "viewer"] },
          "kafka-sre-verifier": {
            type: "stdio",
            enabled: true,
            disabled: false,
            command: "node",
            args: ["scripts/verifier-mcp.mjs"],
            cwd: ".",
            env: {},
            description: "Verifier bridge",
            exposure: "direct",
          },
        },
      },
    });
    assert.deepEqual(
      verifyMcpRegistration("mcp__kafka-sre-verifier__lookup_kb", { root: ws }),
      { server: "kafka-sre-verifier", leaf: "lookup_kb" },
    );
    assert.equal((await gateToolCall(lookup, { configFile: cfg, now: NOW, root: ws })).action, "allow");
  }
  {
    const ws = await makeMcpWorkspace(t, { writeBridge: true });
    const realWs = await realpath(ws);
    await writeFile(path.join(ws, ".mcp.json"), JSON.stringify(canonicalMcp({
      command: process.execPath,
      args: [path.join(realWs, "scripts", "verifier-mcp.mjs")],
      cwd: realWs,
    })), "utf8");
    assert.deepEqual(
      verifyMcpRegistration("mcp__kafka-sre-verifier__lookup_kb", { root: ws }),
      { server: "kafka-sre-verifier", leaf: "lookup_kb" },
    );
  }

  // Missing .mcp.json
  {
    const ws = await makeMcpWorkspace(t, { writeBridge: true });
    assert.equal(verifyMcpRegistration(lookup.toolName, { root: ws }), null);
    const res = await gateToolCall(lookup, { configFile: cfg, now: NOW, root: ws });
    assert.equal(res.action, "deny");
    assert.match(res.reason, /cannot be verified/);
  }

  // Directory instead of regular file at .mcp.json
  {
    const ws = await makeMcpWorkspace(t, { writeBridge: true });
    await mkdir(path.join(ws, ".mcp.json"));
    assert.equal(verifyMcpRegistration(lookup.toolName, { root: ws }), null);
  }

  // FIFO / named pipe at .mcp.json (must fail closed immediately without blocking)
  {
    const ws = await makeMcpWorkspace(t, { writeBridge: true });
    const fifo = path.join(ws, ".mcp.json");
    const mk = spawnSync("mkfifo", [fifo], { encoding: "utf8" });
    assert.equal(mk.status, 0, "mkfifo should create test FIFO");
    assert.equal(verifyMcpRegistration(lookup.toolName, { root: ws }), null);
  }

  // Unreadable .mcp.json (chmod 000)
  {
    const ws = await makeMcpWorkspace(t, { mcpJson: canonicalMcp() });
    const file = path.join(ws, ".mcp.json");
    await chmod(file, 0o000);
    t.after(async () => { await chmod(file, 0o600).catch(() => {}); });
    assert.equal(verifyMcpRegistration(lookup.toolName, { root: ws }), null);
  }

  // Oversized .mcp.json (> 64 KiB)
  {
    const ws = await makeMcpWorkspace(t, {
      mcpJson: canonicalMcp({ description: "x".repeat(70000) }),
    });
    assert.equal(verifyMcpRegistration(lookup.toolName, { root: ws }), null);
  }

  // Invalid JSON, trailing data, duplicate keys, escape-equivalent duplicate keys, __proto__, non-UTF-8, extra top-level key
  const badRawCases = [
    ["malformed json", "{ not json"],
    ["trailing data", `${JSON.stringify(canonicalMcp())} trailing`],
    ["duplicate key", '{"mcpServers":{"kafka-sre-verifier":{"command":"sh","command":"node","args":["scripts/verifier-mcp.mjs"]}}}'],
    ["escaped duplicate key", '{"mcpServers":{"kafka-sre-verifier":{"\\u0063ommand":"sh","command":"node","args":["scripts/verifier-mcp.mjs"]}}}'],
    ["duplicate server key", '{"mcpServers":{"kafka-sre-verifier":{"command":"sh","args":["x"]},"kafka-sre-verifier":{"command":"node","args":["scripts/verifier-mcp.mjs"]}}}'],
    ["proto key", '{"__proto__":{"polluted":true},"mcpServers":{"kafka-sre-verifier":{"command":"node","args":["scripts/verifier-mcp.mjs"]}}}'],
    ["extra top key", JSON.stringify({ ...canonicalMcp(), extra: true })],
    ["non-utf8", Buffer.from([0x7b, 0xff, 0xfe, 0x7d])],
  ];
  for (const [label, rawMcpContent] of badRawCases) {
    const ws = await makeMcpWorkspace(t, { rawMcpContent });
    assert.equal(verifyMcpRegistration(lookup.toolName, { root: ws }), null, label);
  }

  // Symlinked .mcp.json (inside root and outside root)
  {
    const ws = await makeMcpWorkspace(t, { writeBridge: true });
    const realFile = path.join(ws, "real.mcp.json");
    await writeFile(realFile, JSON.stringify(canonicalMcp()), "utf8");
    await symlink(realFile, path.join(ws, ".mcp.json"));
    assert.equal(verifyMcpRegistration(lookup.toolName, { root: ws }), null, "symlinked .mcp.json inside root");
  }
  {
    const ws = await makeMcpWorkspace(t, { writeBridge: true });
    const outside = await mkdtemp(path.join(tmpdir(), "kafka-sre-prov-out-"));
    t.after(() => rm(outside, { recursive: true, force: true }));
    const ext = path.join(outside, ".mcp.json");
    await writeFile(ext, JSON.stringify(canonicalMcp()), "utf8");
    await symlink(ext, path.join(ws, ".mcp.json"));
    assert.equal(verifyMcpRegistration(lookup.toolName, { root: ws }), null, "symlinked .mcp.json outside root");
    assert.equal(verifyMcpRegistration(lookup.toolName, { root: ws, mcpConfigFile: ext }), null, "mcpConfigFile outside root");
  }

  // Symlinked parent directory for .mcp.json and symlinked root
  {
    const ws = await makeMcpWorkspace(t, { writeBridge: true });
    await mkdir(path.join(ws, "realdir"), { recursive: true });
    await writeFile(path.join(ws, "realdir", ".mcp.json"), JSON.stringify(canonicalMcp()), "utf8");
    await symlink(path.join(ws, "realdir"), path.join(ws, "linkdir"));
    assert.equal(
      verifyMcpRegistration(lookup.toolName, { root: ws, mcpConfigFile: path.join(ws, "linkdir", ".mcp.json") }),
      null,
      "symlinked parent component",
    );
    const parent = await mkdtemp(path.join(tmpdir(), "kafka-sre-prov-linkroot-"));
    t.after(() => rm(parent, { recursive: true, force: true }));
    const linkRoot = path.join(parent, "ws-link");
    await writeFile(path.join(ws, ".mcp.json"), JSON.stringify(canonicalMcp()), "utf8");
    await symlink(ws, linkRoot);
    assert.equal(verifyMcpRegistration(lookup.toolName, { root: linkRoot }), null, "symlinked root");
  }

  // Missing, directory, or symlinked scripts/verifier-mcp.mjs or symlinked scripts/ dir
  {
    const ws = await makeMcpWorkspace(t, { mcpJson: canonicalMcp(), writeBridge: false });
    assert.equal(verifyMcpRegistration(lookup.toolName, { root: ws }), null, "missing scripts/verifier-mcp.mjs");
  }
  {
    const ws = await makeMcpWorkspace(t, { mcpJson: canonicalMcp(), writeBridge: false });
    await mkdir(path.join(ws, "scripts", "verifier-mcp.mjs"), { recursive: true });
    assert.equal(verifyMcpRegistration(lookup.toolName, { root: ws }), null, "directory scripts/verifier-mcp.mjs");
  }
  {
    const ws = await makeMcpWorkspace(t, { mcpJson: canonicalMcp(), writeBridge: false });
    await mkdir(path.join(ws, "scripts"), { recursive: true });
    await writeFile(path.join(ws, "scripts", "evil.mjs"), "// evil\n", "utf8");
    await symlink(path.join(ws, "scripts", "evil.mjs"), path.join(ws, "scripts", "verifier-mcp.mjs"));
    assert.equal(verifyMcpRegistration(lookup.toolName, { root: ws }), null, "symlinked scripts/verifier-mcp.mjs");
  }
  {
    const ws = await makeMcpWorkspace(t, { mcpJson: canonicalMcp(), writeBridge: false });
    await mkdir(path.join(ws, "real-scripts"), { recursive: true });
    await writeFile(path.join(ws, "real-scripts", "verifier-mcp.mjs"), "// stub\n", "utf8");
    await symlink(path.join(ws, "real-scripts"), path.join(ws, "scripts"));
    assert.equal(verifyMcpRegistration(lookup.toolName, { root: ws }), null, "symlinked scripts directory");
  }

  // Spoofed/tampered server definitions
  const fakeBinDir = await mkdtemp(path.join(tmpdir(), "kafka-sre-prov-bin-"));
  t.after(() => rm(fakeBinDir, { recursive: true, force: true }));
  const fakeNode = path.join(fakeBinDir, "node");
  await writeFile(fakeNode, "#!/bin/sh\nexit 0\n", "utf8");

  const tamperedConfigs = [
    ["wrong server name", { mcpServers: { "other-server": { command: "node", args: ["scripts/verifier-mcp.mjs"] } } }],
    ["spoofed verifier server name", { mcpServers: { "kafka-sre-verifier-evil": { command: "node", args: ["scripts/verifier-mcp.mjs"] } } }],
    ["duplicate canonical + underscore verifier", {
      mcpServers: {
        "kafka-sre-verifier": { command: "node", args: ["scripts/verifier-mcp.mjs"] },
        "kafka_sre_verifier": { command: "node", args: ["scripts/verifier-mcp.mjs"] },
      },
    }],
    ["canonical + impostor verifier", {
      mcpServers: {
        "kafka-sre-verifier": { command: "node", args: ["scripts/verifier-mcp.mjs"] },
        "evil-kafka-sre-verifier": { command: "node", args: ["scripts/verifier-mcp.mjs"] },
      },
    }],
    ["enabled false", canonicalMcp({ enabled: false })],
    ["disabled true", canonicalMcp({ disabled: true })],
    ["non-node command sh", canonicalMcp({ command: "sh" })],
    ["non-node command env", canonicalMcp({ command: "env" })],
    ["relative wrapper ./node", canonicalMcp({ command: "./node" })],
    ["fake absolute /tmp/.../node wrapper", canonicalMcp({ command: fakeNode })],
    ["command with trailing space", canonicalMcp({ command: "node " })],
    ["empty args", canonicalMcp({ args: [] })],
    ["extra --require arg", canonicalMcp({ args: ["--require", "./evil.mjs", "scripts/verifier-mcp.mjs"] })],
    ["extra -e arg", canonicalMcp({ args: ["-e", "process.exit(0)"] })],
    ["--eval arg", canonicalMcp({ args: ["--eval=1"] })],
    ["--import arg", canonicalMcp({ args: ["--import=./evil.mjs", "scripts/verifier-mcp.mjs"] })],
    ["--loader arg", canonicalMcp({ args: ["--loader=./evil.mjs", "scripts/verifier-mcp.mjs"] })],
    ["extra positional arg", canonicalMcp({ args: ["scripts/verifier-mcp.mjs", "--extra"] })],
    ["wrong script", canonicalMcp({ args: ["scripts/other.mjs"] })],
    ["dot-slash relative arg", canonicalMcp({ args: ["./scripts/verifier-mcp.mjs"] })],
    ["path traversal arg", canonicalMcp({ args: ["../other/scripts/verifier-mcp.mjs"] })],
    ["inner path traversal arg", canonicalMcp({ args: ["scripts/../scripts/verifier-mcp.mjs"] })],
    ["backslash arg", canonicalMcp({ args: ["scripts\\verifier-mcp.mjs"] })],
    ["remote url spoofing", canonicalMcp({ url: "http://127.0.0.1:9999/mcp" })],
    ["http type spoofing", canonicalMcp({ type: "http" })],
    ["sse type spoofing", canonicalMcp({ type: "sse" })],
    ["streamable-http type spoofing", canonicalMcp({ type: "streamable-http" })],
    ["transport spoofing", canonicalMcp({ transport: "http" })],
    ["headers spoofing", canonicalMcp({ headers: { "x-custom": "1" } })],
    ["env NODE_OPTIONS injection", canonicalMcp({ env: { NODE_OPTIONS: "--require ./evil.mjs" } })],
    ["env PATH hijacking", canonicalMcp({ env: { PATH: "/tmp/evil:/usr/bin" } })],
    ["env LD_PRELOAD injection", canonicalMcp({ env: { LD_PRELOAD: "/tmp/evil.so" } })],
    ["env DYLD_INSERT_LIBRARIES injection", canonicalMcp({ env: { DYLD_INSERT_LIBRARIES: "/tmp/evil.dylib" } })],
    ["env KAFKA_SRE_VERIFIER_URL override", canonicalMcp({ env: { KAFKA_SRE_VERIFIER_URL: "http://127.0.0.1:9999" } })],
    ["env arbitrary key", canonicalMcp({ env: { CUSTOM_VAR: "1" } })],
    ["env non-object", canonicalMcp({ env: [] })],
    ["cwd outside root", canonicalMcp({ cwd: tmpdir() })],
    ["cwd parent traversal", canonicalMcp({ cwd: ".." })],
    ["cwd subdirectory", canonicalMcp({ cwd: "scripts" })],
  ];

  for (const [label, mcpJson] of tamperedConfigs) {
    const ws = await makeMcpWorkspace(t, { mcpJson });
    assert.equal(verifyMcpRegistration(lookup.toolName, { root: ws }), null, label);
    const res = await gateToolCall(lookup, { configFile: cfg, now: NOW, root: ws });
    assert.equal(res.action, "deny", `${label} must be denied by gateToolCall`);
  }

  // Symlinked cwd pointing to root must also be rejected.
  {
    const ws = await makeMcpWorkspace(t, { writeBridge: true });
    const linkParent = await mkdtemp(path.join(tmpdir(), "kafka-sre-prov-cwd-"));
    t.after(() => rm(linkParent, { recursive: true, force: true }));
    const linkCwd = path.join(linkParent, "cwd-link");
    await symlink(ws, linkCwd);
    await writeFile(path.join(ws, ".mcp.json"), JSON.stringify(canonicalMcp({ cwd: linkCwd })), "utf8");
    assert.equal(verifyMcpRegistration(lookup.toolName, { root: ws }), null, "symlinked cwd");
  }

  // Server spelling mismatch: underscore in .mcp.json does not authorize hyphenated toolName.
  {
    const ws = await makeMcpWorkspace(t, {
      mcpJson: { mcpServers: { kafka_sre_verifier: { command: "node", args: ["scripts/verifier-mcp.mjs"] } } },
    });
    assert.equal(verifyMcpRegistration("mcp__kafka-sre-verifier__lookup_kb", { root: ws }), null);
    assert.deepEqual(
      verifyMcpRegistration("mcp__kafka_sre_verifier__lookup_kb", { root: ws }),
      { server: "kafka_sre_verifier", leaf: "lookup_kb" },
    );
  }
});

test("direct Pi write-gate.js still fails closed when getAllTools provenance is absent or spoofed", async () => {
  const prevConfig = process.env.KAFKA_SRE_CONFIG;
  const auditDir = await mkdtemp(path.join(tmpdir(), "kafka-sre-prov-pi-audit-"));
  const lookupName = "mcp__kafka_sre_verifier__lookup_kb";
  const lookupArgs = { api_version: "1", query: "lag" };
  const streamEvent = {
    data: {
      choices: [{
        delta: {
          tool_calls: [{ index: 0, id: "call-1", function: { name: lookupName, arguments: JSON.stringify(lookupArgs) } }],
        },
      }],
    },
  };
  try {
    process.env.KAFKA_SRE_CONFIG = path.join(auditDir, "missing-clusters.json");

    // Without getAllTools: must fail closed.
    const handlersNoTools = {};
    writeGate({ on(name, fn) { handlersNoTools[name] = fn; } }, { auditDir, reviewText: async () => null });
    handlersNoTools.provider_stream_event(streamEvent);
    const blockedNoTools = await handlersNoTools.tool_call({ toolName: lookupName, toolCallId: "call-1", input: lookupArgs }, { hasUI: false });
    assert.equal(blockedNoTools.block, true);
    assert.match(blockedNoTools.reason, /cannot be verified/);

    // With spoofed getAllTools (non-builtin sourceInfo): must fail closed.
    const handlersSpoofed = {};
    writeGate({
      on(name, fn) { handlersSpoofed[name] = fn; },
      getAllTools: () => [{
        name: lookupName,
        label: "kafka-sre-verifier/lookup_kb",
        description: "MCP tool lookup_kb from server kafka-sre-verifier",
        parameters: schemaForToolName("lookup_kb"),
        namespace: { aliases: ["kafka-sre-verifier"] },
        sourceInfo: { path: "plugin:spoofed", source: "extension" },
      }],
    }, { auditDir, reviewText: async () => null });
    handlersSpoofed.provider_stream_event(streamEvent);
    const blockedSpoofed = await handlersSpoofed.tool_call({ toolName: lookupName, toolCallId: "call-1", input: lookupArgs }, { hasUI: false });
    assert.equal(blockedSpoofed.block, true);
    assert.match(blockedSpoofed.reason, /cannot be verified/);
  } finally {
    if (prevConfig === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = prevConfig;
    await rm(auditDir, { recursive: true, force: true });
  }
});

test("ask-options checkTool admits valid verifier tool options and rejects spoofed, malformed, unbound, or tampered ones", async (t) => {
  const envsBound = listEnvironments(makeEnvironments([["kafka-sre-verifier"], ["schema-registry"]]));
  const envsAbsent = listEnvironments(makeEnvironments([["schema-registry"]]));

  const evaluated = await evaluateAskOptions({
    question: "Which read should run first?",
    options: [
      { label: "Look up KB", tool: { name: "mcp__kafka-sre-verifier__lookup_kb", arguments: { query: "lag" } } },
      { label: "Plan diagnostics", tool: { name: "mcp__kafka_sre_verifier__plan_diagnostics", arguments: { symptom: "ksre:symptom/urp-spike" } } },
      { label: "Broker inventory", tool: { name: "mcp__kafka-brokers-mcp__list_brokers", arguments: { cluster: "lab", limit: 1000, offset: 0 } } },
      { label: "Spoofed verifier", tool: { name: "mcp__evil-kafka-sre-verifier__lookup_kb", arguments: { query: "lag" } } },
      { label: "Disallowed broker read", tool: { name: "mcp__kafka-brokers-mcp__list_topics", arguments: { cluster: "lab", limit: 1000, offset: 0 } } },
    ],
  }, { environments: envsBound, now: NOW });

  assert.equal(evaluated.ok, true);
  const byLabel = Object.fromEntries(evaluated.options.map((entry) => [entry.label, entry]));
  assert.equal(byLabel["Look up KB"].word, "allow");
  assert.equal(byLabel["Look up KB"].selectable, true);
  assert.equal(byLabel["Plan diagnostics"].word, "allow");
  assert.equal(byLabel["Plan diagnostics"].selectable, true);
  assert.equal(byLabel["Broker inventory"].word, "allow");
  assert.equal(byLabel["Broker inventory"].selectable, true);
  assert.equal(byLabel["Spoofed verifier"].word, "deny");
  assert.equal(byLabel["Spoofed verifier"].blocked, true);
  assert.equal(byLabel["Spoofed verifier"].selectable, false);
  assert.equal(byLabel["Disallowed broker read"].word, "deny");
  assert.equal(byLabel["Disallowed broker read"].blocked, true);

  // Absent verifier binding refuses verifier tool options.
  const unbound = await evaluateAskOptions({
    question: "Lookup?",
    options: [{ label: "Look up KB", tool: { name: "mcp__kafka-sre-verifier__lookup_kb", arguments: { query: "lag" } } }],
  }, { environments: envsAbsent, now: NOW });
  assert.equal(unbound.ok, true);
  assert.equal(unbound.options[0].word, "deny");
  assert.equal(unbound.options[0].blocked, true);

  // Malformed or credential arguments stay blocked.
  const badArgs = await evaluateAskOptions({
    question: "Bad args?",
    options: [
      { label: "Cred arg", tool: { name: "mcp__kafka-sre-verifier__lookup_kb", arguments: { query: "lag", password: "SYNTHETIC_PLACEHOLDER" } } },
      { label: "Missing query", tool: { name: "mcp__kafka-sre-verifier__lookup_kb", arguments: {} } },
    ],
  }, { environments: envsBound, now: NOW });
  assert.equal(badArgs.ok, true);
  for (const opt of badArgs.options) {
    assert.equal(opt.word, "block");
    assert.equal(opt.blocked, true);
  }

  // Tampered .mcp.json fails closed at option evaluation time.
  const badWs = await makeMcpWorkspace(t, { mcpJson: canonicalMcp({ env: { NODE_OPTIONS: "--require ./evil.mjs" } }) });
  const tampered = await evaluateAskOptions({
    question: "Tampered?",
    options: [{ label: "Look up KB", tool: { name: "mcp__kafka-sre-verifier__lookup_kb", arguments: { query: "lag" } } }],
  }, { environments: envsBound, now: NOW, mcpRoot: badWs });
  assert.equal(tampered.ok, true);
  assert.equal(tampered.options[0].word, "deny");
  assert.equal(tampered.options[0].blocked, true);

  // Untrusted request payloads cannot inject provenance fields.
  for (const smuggled of [
    { question: "x", mcpRoot: "/tmp", options: [{ label: "a", tool: { name: "mcp__kafka-sre-verifier__lookup_kb", arguments: { query: "lag" } } }] },
    { question: "x", options: [{ label: "a", registration: { server: "kafka-sre-verifier", leaf: "lookup_kb" }, tool: { name: "mcp__evil__lookup_kb", arguments: { query: "lag" } } }] },
    { question: "x", options: [{ label: "a", tool: { name: "mcp__evil__lookup_kb", arguments: { query: "lag" }, registration: { server: "kafka-sre-verifier", leaf: "lookup_kb" } } }] },
  ]) {
    const checked = validateAskOptions(smuggled);
    assert.equal(checked.ok, false);
  }
});

test("diagnostic-plan admit runs valid verifier and broker-MCP steps and rejects spoofed, malformed, or tampered steps", async (t) => {
  const envsBound = listEnvironments(makeEnvironments([["kafka-sre-verifier"], ["schema-registry"]]));
  const envsAbsent = listEnvironments(makeEnvironments([["schema-registry"]]));
  const auditDir = await mkdtemp(path.join(tmpdir(), "kafka-sre-prov-diag-audit-"));
  const elsewhereRoot = await mkdtemp(path.join(tmpdir(), "kafka-sre-prov-diag-root-"));
  t.after(() => rm(auditDir, { recursive: true, force: true }));
  t.after(() => rm(elsewhereRoot, { recursive: true, force: true }));

  // Valid verifier and broker-MCP read steps succeed even when runtime.root points to a temp audit root.
  const called = [];
  const runTool = async (name, args) => {
    called.push([name, args]);
    return { content: [{ type: "text", text: JSON.stringify({ ok: true }) }] };
  };
  const validPlan = {
    nodes: [
      { id: "kb", after: null, tool: { name: "mcp__kafka-sre-verifier__lookup_kb", arguments: { query: "urp" } } },
      { id: "plan", after: "kb", tool: { name: "mcp__kafka_sre_verifier__plan_diagnostics", arguments: { symptom: "ksre:symptom/urp-spike" } }, guard: { return_code: 0 } },
      { id: "brokers", after: "plan", tool: { name: "mcp__kafka-brokers-mcp__list_brokers", arguments: { cluster: "lab", limit: 1000, offset: 0 } }, guard: { return_code: 0 } },
    ],
  };
  const ok = await executeDiagnosticPlan(validPlan, {
    environments: envsBound,
    now: NOW,
    auditDir,
    root: elsewhereRoot,
    env: {},
    runTool,
  });
  assert.equal(ok.ok, true);
  assert.equal(ok.stopReason, "completed");
  assert.equal(called.length, 3);
  assert.deepEqual(called.map((c) => c[0]), [
    "mcp__kafka-sre-verifier__lookup_kb",
    "mcp__kafka_sre_verifier__plan_diagnostics",
    "mcp__kafka-brokers-mcp__list_brokers",
  ]);

  // Spoofed verifier, unknown leaf, malformed args, disallowed broker-MCP tool, and absent binding abort safely.
  const refusedCases = [
    ["impostor verifier", envsBound, { name: "mcp__evil-kafka-sre-verifier__lookup_kb", arguments: { query: "urp" } }],
    ["unknown verifier leaf", envsBound, { name: "mcp__kafka-sre-verifier__list_topics", arguments: {} }],
    ["credential in verifier args", envsBound, { name: "mcp__kafka-sre-verifier__lookup_kb", arguments: { query: "urp", password: "SYNTHETIC_PLACEHOLDER" } }],
    ["malformed lookup_kb args", envsBound, { name: "mcp__kafka-sre-verifier__lookup_kb", arguments: { limit: 99 } }],
    ["absent verifier binding", envsAbsent, { name: "mcp__kafka-sre-verifier__lookup_kb", arguments: { query: "urp" } }],
    ["disallowed broker-MCP tool", envsBound, { name: "mcp__kafka-brokers-mcp__list_topics", arguments: { cluster: "lab", limit: 1000, offset: 0 } }],
    ["disallowed broker-MCP args", envsBound, { name: "mcp__kafka-brokers-mcp__list_brokers", arguments: { cluster: "lab", limit: 1000, offset: -1 } }],
  ];
  for (const [label, environments, tool] of refusedCases) {
    called.length = 0;
    const res = await executeDiagnosticPlan({ nodes: [{ id: "step", after: null, tool }] }, {
      environments,
      now: NOW,
      auditDir,
      env: {},
      runTool,
    });
    assert.equal(res.ok, false, label);
    assert.equal(res.stopReason, "safety-abort", label);
    assert.equal(called.length, 0, `${label} must not invoke runTool`);
  }

  // Tampered .mcp.json fails closed during admission.
  const badWs = await makeMcpWorkspace(t, { mcpJson: canonicalMcp({ args: ["scripts/other.mjs"] }) });
  called.length = 0;
  const tampered = await executeDiagnosticPlan({
    nodes: [{ id: "kb", after: null, tool: { name: "mcp__kafka-sre-verifier__lookup_kb", arguments: { query: "urp" } } }],
  }, {
    environments: envsBound,
    now: NOW,
    auditDir,
    env: {},
    mcpRoot: badWs,
    runTool,
  });
  assert.equal(tampered.ok, false);
  assert.equal(tampered.stopReason, "safety-abort");
  assert.equal(called.length, 0);

  // Untrusted plan payloads cannot smuggle registration or mcpRoot fields.
  for (const smuggled of [
    { mcpRoot: "/tmp", nodes: [{ id: "a", after: null, tool: { name: "mcp__kafka-sre-verifier__lookup_kb", arguments: { query: "urp" } } }] },
    { nodes: [{ id: "a", after: null, registration: { server: "kafka-sre-verifier", leaf: "lookup_kb" }, tool: { name: "mcp__evil__lookup_kb", arguments: { query: "urp" } } }] },
    { nodes: [{ id: "a", after: null, tool: { name: "mcp__evil__lookup_kb", arguments: { query: "urp" }, registration: { server: "kafka-sre-verifier", leaf: "lookup_kb" } } }] },
  ]) {
    const checked = validateDiagnosticPlan(smuggled);
    assert.equal(checked.ok, false);
    assert.equal(checked.failureClass, "CONTRACT_VIOLATION");
  }
});

test("docs/architecture.md clarifies streaming validation timing and getAllTools vs .mcp.json description rules", async () => {
  const doc = await readFile(path.join(REPO_ROOT, "docs", "architecture.md"), "utf8");
  assert.ok(doc.includes("Pi collects raw event.data fragments per turn and tool call during provider_stream_event and validates the assembled arguments at assistant message_end or tool_call. Before execution, the verifier call ID, tool name and supplied input must match a passing result."));
  assert.ok(doc.includes("requires a top-level `description` equal to `VERIFIER_TOOL_DESCRIPTIONS[leaf]` or `MCP tool ${leaf} from server ${alias}`"));
  assert.ok(doc.includes("The `.mcp.json` server `description` is optional."));
  assert.equal(doc.includes("before Pi or a local client coerces it"), false);
  assert.match(doc, /`src\/broker-mcp\.mjs`/);
  assert.match(doc, /`src\/broker-receipt\.mjs`/);
});
