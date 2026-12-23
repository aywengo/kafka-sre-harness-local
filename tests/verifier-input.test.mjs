import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { ONTOLOGY_PIN } from "../src/ontology-pin.mjs";
import { canonicalArgumentError, decodeStrictJson, validateSchema } from "../src/verifier-input.mjs";
import { callVerifier } from "../src/verifier.mjs";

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
