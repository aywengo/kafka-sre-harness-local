import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { ONTOLOGY_PIN } from "../src/ontology-pin.mjs";
import { validateSchema } from "../src/verifier-input.mjs";
import { canonicalJson, VERIFIER_COMMIT, VERIFIER_TOOLS } from "../src/verifier.mjs";
import { startPinnedVerifier } from "./pinned-verifier.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

function schema(name) {
  return JSON.parse(readFileSync(path.join(root, "src/verifier-schemas", `${name}.input.json`), "utf8"));
}

const pins = {
  api_version: "1",
  expected_ontology_version: ONTOLOGY_PIN.version,
  expected_bundle_digest: ONTOLOGY_PIN.bundle_digest,
};

test("the verifier commit pin is unchanged and all eight input schemas load", () => {
  assert.equal(VERIFIER_COMMIT, "5177468262ff8310366be5f49df1222eab718d98");
  assert.deepEqual(VERIFIER_TOOLS, [
    "check_action",
    "plan_diagnostics",
    "check_config",
    "check_manifest",
    "check_command",
    "lookup_fact_frames",
    "lookup_kb",
    "evaluate_risk",
  ]);
  for (const name of VERIFIER_TOOLS) {
    const body = schema(name);
    assert.equal(body.type, "object", name);
    assert.equal(body.additionalProperties, false, name);
    assert.ok(Array.isArray(body.required) && body.required.includes("api_version"), name);
  }
  assert.equal(ONTOLOGY_PIN.version, "0.4.0");
  assert.equal(ONTOLOGY_PIN.git_commit, "97b7c5fec8ea7598efd30608c633089a6e914057");
  assert.equal(ONTOLOGY_PIN.bundle_digest, "sha256:df2764d9596b00a80bcd1347d3dcd929ff0ae953e5c356889e0a408fcee91232");
  assert.equal(ONTOLOGY_PIN.pin_status, "release");
  assert.equal(ONTOLOGY_PIN.release_tag, "v0.4.0");
});

test("live descriptors from the pinned verifier match the eight vendored input schemas", { timeout: 400000 }, async () => {
  const service = await startPinnedVerifier();
  try {
    const response = await fetch(`${service.url}/v1/tools`);
    assert.equal(response.status, 200);
    const body = await response.json();
    assert.equal(body.api_version, "1");
    const names = body.tools.map((tool) => tool.name).sort();
    assert.deepEqual(names, [...VERIFIER_TOOLS].sort());
    for (const tool of body.tools) {
      assert.equal(canonicalJson(tool.inputSchema), canonicalJson(schema(tool.name)), tool.name);
    }
  } finally {
    service.stop();
  }
});

// The quoted form is the three-character XML token: a quotation mark, the digit, and a quotation mark.
const QUOTED_API_VERSION = '"1"';

function enumLists(node, found = []) {
  if (!node || typeof node !== "object") return found;
  if (Array.isArray(node)) {
    for (const item of node) enumLists(item, found);
    return found;
  }
  if (Array.isArray(node.enum)) found.push(node.enum);
  for (const value of Object.values(node)) enumLists(value, found);
  return found;
}

test("api_version is the one-character string 1 on all eight vendored input schemas", () => {
  assert.equal([...QUOTED_API_VERSION].length, 3);
  const withMaxLength = new Set(["lookup_kb", "lookup_fact_frames"]);
  for (const name of VERIFIER_TOOLS) {
    const body = schema(name);
    const prop = body.properties.api_version;
    assert.equal(prop.type, "string", name);
    assert.equal(prop.const, "1", name);
    assert.equal(Object.hasOwn(prop, "maxLength"), withMaxLength.has(name), name);
    if (withMaxLength.has(name)) assert.equal(prop.maxLength, 1, name);
    assert.equal(validateSchema("1", prop).ok, true, name);
    assert.equal(validateSchema(1, prop).ok, false, name);
    assert.equal(validateSchema(QUOTED_API_VERSION, prop).ok, false, name);
    assert.equal(validateSchema(" 1 ", prop).ok, false, name);
    assert.equal(validateSchema(null, prop).ok, false, name);
    for (const values of enumLists(body)) {
      for (const value of values) assert.equal(typeof value, "string", name);
    }
  }
});

test("check_manifest accepts one of manifest or manifest_yaml and rejects both", () => {
  const body = schema("check_manifest");
  const manifest = { apiVersion: "kafka.strimzi.io/v1beta2", kind: "KafkaTopic", metadata: { name: "orders" } };
  assert.equal(validateSchema({ ...pins, manifest }, body).ok, true);
  assert.equal(validateSchema({ ...pins, manifest_yaml: "apiVersion: v1\nkind: ConfigMap\n" }, body).ok, true);
  assert.equal(validateSchema({ ...pins, manifest, manifest_yaml: "apiVersion: v1\nkind: ConfigMap\n" }, body).ok, false);
  assert.equal(validateSchema({ ...pins }, body).ok, false);
  assert.equal(body.properties.manifest.additionalProperties, true);
  assert.equal(body.properties.manifest_yaml.maxLength, 200000);
  assert.deepEqual(body.oneOf.map((branch) => branch.required), [["manifest"], ["manifest_yaml"]]);
});

test("check_config and check_command keep their bounds, and a string is not an integer", () => {
  const config = schema("check_config");
  assert.equal(config.properties.config.maxProperties, 256);
  assert.equal(config.properties.config.propertyNames.pattern, "^[A-Za-z][A-Za-z0-9._-]{0,200}$");
  const good = { ...pins, gate_context: "tool-execution", scope: "topic", config: { "min.insync.replicas": "3", "replication.factor": 1, enabled: true } };
  assert.equal(validateSchema(good, config).ok, true);
  const wide = { ...good, config: Object.fromEntries(Array.from({ length: 257 }, (_, index) => [`k${index}`, "1"])) };
  assert.equal(validateSchema(wide, config).ok, false);
  assert.equal(validateSchema({ ...good, config: { "1bad": "1" } }, config).ok, false);
  const command = schema("check_command");
  assert.equal(validateSchema({ ...pins, command: ["kubectl", "get", "pods"] }, command).ok, true);
  assert.equal(validateSchema({ ...pins, command: "" }, command).ok, false);
  const lookup = schema("lookup_kb");
  assert.equal(lookup.properties.limit.default, 5);
  const query = { ...pins, query: "disk" };
  assert.equal(validateSchema(query, lookup).ok, true);
  assert.equal(Object.hasOwn(query, "limit"), false);
  assert.match(validateSchema({ ...query, limit: "3" }, lookup).error, /not an integer/);
  assert.equal(validateSchema({ ...query, version: "4.0.0" }, lookup).ok, false);
});

test("evaluate_risk publishes deterministic_result from the pinned verdict, without dialect or judge", () => {
  const body = schema("evaluate_risk");
  const node = body.properties.deterministic_result.allOf[0];
  assert.equal(node.$id, "urn:ksre-verifier:deterministic-result");
  assert.equal(node.$schema, undefined);
  assert.equal(node.properties.judge, undefined);
  assert.equal(Object.hasOwn(node, "$defs"), true);
  assert.ok(node.required.includes("contract_version"));
  const call = {
    ...pins,
    gate_context: "proposal",
    deterministic_result: {
      contract_version: "0.4.0",
      gate_context: "proposal",
      deterministic_verdict: "pass",
      verdict: "pass",
      violations: [],
    },
    proposal: { kind: "mutation", summary: "Restart broker 0 after the in-sync replicas recover." },
  };
  assert.equal(validateSchema(call, body).ok, true);
  const judged = structuredClone(call);
  judged.deterministic_result.judge = { action: "annotate" };
  assert.equal(validateSchema(judged, body).ok, false);
  assert.equal(validateSchema({ ...call, deterministic_result: { ...call.deterministic_result, contract_version: "0.4" } }, body).ok, false);
});
