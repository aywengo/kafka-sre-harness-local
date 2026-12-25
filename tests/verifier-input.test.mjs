import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { ONTOLOGY_PIN } from "../src/ontology-pin.mjs";
import { canonicalArgumentError, decodeStrictJson, validateSchema } from "../src/verifier-input.mjs";
import { VERIFIER_TOOLS, callVerifier } from "../src/verifier.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const PIN = { version: ONTOLOGY_PIN.version, bundleDigest: ONTOLOGY_PIN.bundle_digest };

function bridgeLine(raw) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [path.join(root, "scripts/verifier-mcp.mjs")], {
      cwd: root,
      env: { PATH: process.env.PATH, KAFKA_SRE_VERIFIER_URL: "http://127.0.0.1:1", KAFKA_SRE_VERIFIER_TIMEOUT_MS: "200" },
      stdio: ["pipe", "pipe", "pipe"],
    });
    let out = "";
    const timer = setTimeout(() => {
      child.kill();
      reject(new Error(`bridge produced no line: ${out}`));
    }, 4000);
    child.stdout.setEncoding("utf8");
    child.stdout.on("data", (chunk) => {
      out += chunk;
      if (!out.includes("\n")) return;
      clearTimeout(timer);
      child.kill();
      resolve(out.slice(0, out.indexOf("\n")));
    });
    child.stdin.write(`${raw}\n`);
  });
}

test("the strict decoder rejects __proto__ and builds null-prototype objects", () => {
  const forbidden = decodeStrictJson('{"__proto__":{"admin":true},"scope":"topic"}');
  assert.equal(forbidden.ok, false);
  assert.equal(forbidden.error, "forbidden key");
  const nested = decodeStrictJson('{"config":{"__proto__":{"admin":true}}}');
  assert.equal(nested.ok, false);
  assert.equal(nested.error, "forbidden key");
  const kept = decodeStrictJson('{"scope":"topic","inner":{"limit":1}}');
  assert.equal(kept.ok, true);
  assert.equal(Object.getPrototypeOf(kept.value), null);
  assert.equal(Object.getPrototypeOf(kept.value.inner), null);
  assert.equal(kept.value.scope, "topic");
  assert.equal(Object.hasOwn(kept.value, "scope"), true);
});

test("the strict decoder rejects duplicate keys, including nested and escape-equivalent keys", () => {
  const nested = decodeStrictJson('{"scope":"broker","inner":{"scope":"broker","scope":"topic"}}');
  assert.equal(nested.ok, false);
  assert.match(nested.error, /duplicate key/);
  const escaped = decodeStrictJson('{"scope":"broker","\\u0073cope":"topic"}');
  assert.equal(escaped.ok, false);
  assert.match(escaped.error, /duplicate key/);
  const ok = decodeStrictJson('{"scope":"broker","inner":{"scope":"topic"}}');
  assert.equal(ok.ok, true);
  assert.equal(ok.value.inner.scope, "topic");
});

test("the strict decoder rejects trailing data, a non-object root, and a non-finite number", () => {
  assert.match(decodeStrictJson('{"a":1} true').error, /trailing data/);
  assert.match(decodeStrictJson("1e309").error, /non-finite number/);
  assert.match(decodeStrictJson("-1e309").error, /non-finite number/);
  const array = decodeStrictJson("[1,2]");
  assert.equal(array.ok, true);
  assert.equal(Array.isArray(array.value), true);
  assert.match(decodeStrictJson("{").error, /malformed JSON/);
  const text = decodeStrictJson('"scope"');
  assert.equal(text.ok, true);
  assert.equal(text.value, "scope");
});

test("schema validation does not coerce types or insert defaults", () => {
  const schema = {
    type: "object",
    additionalProperties: false,
    required: ["scope"],
    properties: {
      scope: { enum: ["topic"] },
      limit: { type: "integer", minimum: 1, maximum: 10, default: 5 },
    },
  };
  const missing = { scope: "topic" };
  assert.equal(validateSchema(missing, schema).ok, true);
  assert.equal(Object.hasOwn(missing, "limit"), false);
  const coerced = validateSchema({ scope: "topic", limit: "3" }, schema);
  assert.equal(coerced.ok, false);
  assert.match(coerced.error, /not an integer/);
  assert.match(validateSchema({ scope: "topic", extra: 1 }, schema).error, /unknown field/);
  assert.match(validateSchema({}, schema).error, /missing required/);
});

test("canonical argument checks reject conflicting pins and ambiguous aliases", () => {
  assert.equal(canonicalArgumentError({ api_version: "2" }, PIN), "conflicting api_version");
  assert.equal(canonicalArgumentError({ expected_ontology_version: "0.2.0" }, PIN), "conflicting expected_ontology_version");
  assert.equal(canonicalArgumentError({ expected_bundle_digest: "sha256:bbbb" }, PIN), "conflicting expected_bundle_digest");
  assert.equal(canonicalArgumentError({ api_version: "1", expected_ontology_version: PIN.version }, PIN), "");
  assert.equal(canonicalArgumentError({ command: ["kubectl"], argv: ["kubectl"] }, PIN), "ambiguous alias");
  assert.equal(canonicalArgumentError({ argv: ["kubectl"] }, PIN), "ambiguous alias");
  assert.equal(canonicalArgumentError({ scope: "topic", kind: "topic" }, PIN), "ambiguous alias");
  assert.equal(canonicalArgumentError({ kind: "topic" }, PIN), "ambiguous alias");
  assert.equal(canonicalArgumentError({ manifest: "kind: ConfigMap", manifest_yaml: "kind: ConfigMap" }, PIN), "ambiguous alias");
  assert.equal(canonicalArgumentError({ manifest: "kind: ConfigMap" }, PIN), "ambiguous alias");
  assert.equal(canonicalArgumentError({ manifest: { apiVersion: "v1", kind: "ConfigMap" } }, PIN), "");
});

test("strict callVerifier rejects a conflicting pin and does not default scope to topic", async () => {
  let sent = 0;
  const fetchImpl = async () => {
    sent += 1;
    throw new Error("sent");
  };
  const conflict = await callVerifier("check_command", {
    command: ["kubectl", "get", "pods"],
    gate_context: "tool-execution",
    expected_ontology_version: "0.2.0",
  }, { strict: true, fetchImpl, baseUrl: "http://127.0.0.1:9" });
  assert.equal(conflict.sent, false);
  assert.equal(conflict.envelope.result.verdict, "block");
  assert.equal(sent, 0);
  const legacy = await callVerifier("check_command", {
    command: ["kubectl", "get", "pods"],
    gate_context: "tool-execution",
    expected_ontology_version: "0.2.0",
  }, { fetchImpl, baseUrl: "http://127.0.0.1:9" });
  assert.equal(legacy.sent, true);
  assert.equal(sent, 1);
  let strictBody;
  const capture = async (_url, init) => {
    strictBody = JSON.parse(init.body);
    throw new Error("sent");
  };
  const bare = await callVerifier("check_config", {
    config: { "retention.ms": "1" },
  }, { strict: true, fetchImpl: capture, baseUrl: "http://127.0.0.1:9" });
  assert.equal(bare.sent, true);
  assert.equal(strictBody.scope, undefined);
  let legacyBody;
  const captureLegacy = async (_url, init) => {
    legacyBody = JSON.parse(init.body);
    throw new Error("sent");
  };
  await callVerifier("check_config", {
    config: { "retention.ms": "1" },
  }, { fetchImpl: captureLegacy, baseUrl: "http://127.0.0.1:9" });
  assert.equal(legacyBody.scope, "topic");
});

test("the bridge line reader uses the strict decoder and publishes bridge metadata", async () => {
  const duplicate = JSON.parse(await bridgeLine('{"jsonrpc":"2.0","id":1,"method":"ping","params":{},"params":{}}'));
  assert.equal(duplicate.error.code, -32700);
  assert.match(duplicate.error.message, /duplicate key/);
  const nested = JSON.parse(await bridgeLine('{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"check_config","arguments":{"scope":"broker","scope":"topic"}}}'));
  assert.match(nested.error.message, /duplicate key/);
  const root = JSON.parse(await bridgeLine("[1,2,3]"));
  assert.match(root.error.message, /not an object/);
  const huge = JSON.parse(await bridgeLine('{"n":1e309}'));
  assert.match(huge.error.message, /non-finite number/);
  const init = JSON.parse(await bridgeLine(JSON.stringify({
    jsonrpc: "2.0",
    id: 3,
    method: "initialize",
    params: { protocolVersion: "2024-11-05", capabilities: {} },
  })));
  assert.equal(init.result.serverInfo.name, "kafka-sre-verifier-bridge");
  assert.equal(init.result.serverInfo.version, "bridge");
  assert.match(init.result.serverInfo.title, /Not the kafka-sre-verifier-mcp service version/);
  assert.notEqual(init.result.serverInfo.version, "0.1.1");
  assert.notEqual(init.result.serverInfo.version, "0.2.0");
});

test("the bridge refuses schema and canonical argument violations before any HTTP forward", async () => {
  const http = await import("node:http");
  const hits = [];
  const server = http.createServer((request, response) => {
    hits.push(request.url);
    response.statusCode = 500;
    response.end("no");
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  const calls = [
    ["missing scope", "check_config", { api_version: "1", config: { "retention.ms": "1" } }],
    ["extra key", "check_config", { api_version: "1", scope: "topic", config: { "retention.ms": "1" }, extra: true }],
    ["over-length string", "lookup_kb", { api_version: "1", query: "q".repeat(513) }],
    ["wrong type", "lookup_kb", { api_version: "1", query: "lag", limit: "5" }],
    ["conflicting pin", "lookup_kb", { api_version: "1", query: "lag", expected_ontology_version: "0.2.0" }],
  ];
  try {
    for (const [label, name, args] of calls) {
      const before = hits.length;
      const line = await new Promise((resolve, reject) => {
        const child = spawn(process.execPath, [path.join(root, "scripts/verifier-mcp.mjs")], {
          cwd: root,
          env: {
            PATH: process.env.PATH,
            KAFKA_SRE_VERIFIER_URL: `http://127.0.0.1:${address.port}`,
            KAFKA_SRE_VERIFIER_TIMEOUT_MS: "200",
          },
          stdio: ["pipe", "pipe", "pipe"],
        });
        let out = "";
        const timer = setTimeout(() => {
          child.kill();
          reject(new Error(`${label} produced no line`));
        }, 4000);
        child.stdout.setEncoding("utf8");
        child.stdout.on("data", (chunk) => {
          out += chunk;
          if (!out.includes("\n")) return;
          clearTimeout(timer);
          child.kill();
          resolve(out.slice(0, out.indexOf("\n")));
        });
        child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: args } })}\n`);
      });
      const body = JSON.parse(line).result.structuredContent;
      assert.equal(body.result.failure_mode, "malformed-reply", label);
      assert.match(body.result.violations[0].rule, /evaluation-error/, label);
      // A schema miss dies in the bridge as a tool-execution block. A conflicting
      // pin is schema-valid, so only the strict client sees it, and a lookup fails
      // closed on the proposal gate as repair. Either way nothing is forwarded.
      const verdict = label === "conflicting pin" ? "repair" : "block";
      assert.equal(body.result.verdict, verdict, label);
      if (label === "conflicting pin") assert.equal(body.result.gate_context, "proposal", label);
      assert.equal(hits.length, before, label);
    }
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

// The quoted form is the three-character XML token: a quotation mark, the digit, and a quotation mark.
const QUOTED_API_VERSION = '"1"';

const VERSION_BASES = {
  check_action: {
    action: { id: "ksre:action/restart-broker" },
    target: { cluster: "demo", namespace: "kafka", kind: "Pod", name: "demo-broker-0" },
  },
  check_command: { command: "kubectl get pods" },
  check_config: { scope: "topic", config: { "retention.ms": "1" } },
  check_manifest: { manifest_yaml: "apiVersion: v1\nkind: ConfigMap\n" },
  evaluate_risk: {
    gate_context: "proposal",
    deterministic_result: {
      contract_version: "0.4.0",
      gate_context: "proposal",
      deterministic_verdict: "pass",
      verdict: "pass",
      violations: [],
    },
    proposal: { kind: "mutation", summary: "Restart broker 0 after the in-sync replicas recover." },
  },
  lookup_fact_frames: { component: "kafka" },
  lookup_kb: { query: "lag" },
  plan_diagnostics: { symptom: "ksre:symptom/broker-crashloop" },
};

test("tools/list serves the string api_version schemas and a bad version makes no HTTP call", { timeout: 20000 }, async () => {
  assert.equal([...QUOTED_API_VERSION].length, 3);
  const http = await import("node:http");
  const hits = [];
  const server = http.createServer((request, response) => {
    const chunks = [];
    request.on("data", (chunk) => chunks.push(chunk));
    request.on("end", () => {
      const text = Buffer.concat(chunks).toString("utf8");
      hits.push({ url: request.url, body: text ? JSON.parse(text) : null });
      response.statusCode = 500;
      response.end("no");
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  const work = mkdtempSync(path.join(tmpdir(), "verifier-mcp-api-version-"));
  const child = spawn(process.execPath, [path.join(root, "scripts/verifier-mcp.mjs")], {
    cwd: root,
    env: {
      PATH: process.env.PATH,
      KAFKA_SRE_VERIFIER_URL: `http://127.0.0.1:${address.port}`,
      KAFKA_SRE_VERIFIER_TIMEOUT_MS: "200",
      KAFKA_SRE_SANDBOX_WORKDIR: work,
    },
    stdio: ["pipe", "pipe", "pipe"],
  });
  let stdout = "";
  const pending = new Map();
  child.stdout.setEncoding("utf8");
  child.stdout.on("data", (chunk) => {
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
  let next = 0;
  function request(method, params) {
    next += 1;
    const id = next;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`mcp ${method} timed out`)), 4000);
      pending.set(id, {
        resolve: (message) => { clearTimeout(timer); resolve(message); },
        reject: (error) => { clearTimeout(timer); reject(error); },
      });
      child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id, method, params })}\n`);
    });
  }
  try {
    const listed = await request("tools/list", {});
    assert.deepEqual(listed.result.tools.map((item) => item.name), [...VERIFIER_TOOLS]);
    assert.equal(hits.length, 0);
    const withMaxLength = new Set(["lookup_kb", "lookup_fact_frames"]);
    for (const tool of listed.result.tools) {
      const file = JSON.parse(readFileSync(path.join(root, "src/verifier-schemas", `${tool.name}.input.json`), "utf8"));
      assert.deepEqual(tool.inputSchema, file, tool.name);
      const prop = tool.inputSchema.properties.api_version;
      assert.equal(prop.type, "string", tool.name);
      assert.equal(prop.const, "1", tool.name);
      assert.equal(Object.hasOwn(prop, "maxLength"), withMaxLength.has(tool.name), tool.name);
      if (withMaxLength.has(tool.name)) assert.equal(prop.maxLength, 1, tool.name);
    }
    const rejected = [
      ["version 2", "2"],
      ["numeric 1", 1],
      ["quoted three-character literal", QUOTED_API_VERSION],
      ["space-padded 1", " 1 "],
      ["null", null],
    ];
    for (const name of VERIFIER_TOOLS) {
      for (const [label, apiVersion] of rejected) {
        const before = hits.length;
        const called = await request("tools/call", {
          name,
          arguments: { ...VERSION_BASES[name], api_version: apiVersion },
        });
        const body = called.result.structuredContent;
        assert.equal(body.result.failure_mode, "malformed-reply", `${name} ${label}`);
        // A schema miss on the proposal gate is the existing fail-closed repair.
        // evaluate_risk is the only one of these calls that names that gate.
        const verdict = name === "evaluate_risk" ? "repair" : "block";
        assert.equal(body.result.verdict, verdict, `${name} ${label}`);
        assert.equal(hits.length, before, `${name} ${label}`);
      }
    }
    for (const name of VERIFIER_TOOLS) {
      for (const [label, args] of [
        ["string 1", { ...VERSION_BASES[name], api_version: "1" }],
        ["missing version", { ...VERSION_BASES[name] }],
      ]) {
        const before = hits.length;
        await request("tools/call", { name, arguments: args });
        assert.equal(hits.length, before + 1, `${name} ${label}`);
        assert.equal(hits.at(-1).body.api_version, "1", `${name} ${label}`);
        assert.equal(Object.hasOwn(args, "api_version"), label === "string 1", `${name} ${label}`);
      }
    }
  } finally {
    child.kill();
    await new Promise((resolve) => child.once("exit", resolve));
    rmSync(work, { recursive: true, force: true });
    await new Promise((resolve) => server.close(resolve));
  }
});
